use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use cloudbuild_protocol::{
    ArchKind, CapabilityProbe, CapabilityProbeKind, CapabilityTag, GpuInfo, MeshAgentMessage,
    MeshHubMessage, NodeCapabilities, NodeId, NodeTelemetry, OsKind, PROTOCOL_VERSION,
    ProbeOutcome, RelayCapability, StorageCapability, extract_semver,
};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::watch;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tracing::{info, warn};

use crate::config::{Config, HostConfig};
use crate::server::{self, JobResourceLimits, ServerState};

#[derive(Debug, Clone)]
pub struct AgentOptions {
    pub host: HostConfig,
    pub node_id: NodeId,
    pub tags: Vec<CapabilityTag>,
    pub state_dir: PathBuf,
    pub docker_image: Option<String>,
    pub max_concurrency: u32,
    pub max_cores: Option<u32>,
    pub max_memory_gb: Option<u64>,
    pub min_free_ram_gb: Option<u64>,
    pub max_load_ratio: Option<f32>,
    pub low_priority: bool,
    pub storage: Option<StorageCapability>,
    pub relay: Option<RelayCapability>,
    /// Optional shared active-jobs counter (also incremented by direct LAN `/direct/ws` sessions).
    pub shared_active_jobs: Option<Arc<AtomicU32>>,
    /// Optional notifier woken when direct LAN or MeshHub jobs start/finish for immediate heartbeats.
    pub heartbeat_wake: Option<Arc<tokio::sync::Notify>>,
}

struct ActiveJobGuard {
    counter: Arc<AtomicU32>,
    wake: Arc<tokio::sync::Notify>,
}

impl ActiveJobGuard {
    fn enter(counter: Arc<AtomicU32>, wake: Arc<tokio::sync::Notify>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        wake.notify_one();
        Self { counter, wake }
    }
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
        self.wake.notify_one();
    }
}

pub fn default_agent_state_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("cloudbuild-agent");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home).join(".cloudbuild").join("agent-state");
    }
    PathBuf::from(".cloudbuild-agent")
}

pub fn detect_hostname() -> String {
    if let Ok(out) = StdCommand::new("hostname").output()
        && out.status.success()
    {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !s.is_empty() {
            return s;
        }
    }
    std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown-host".to_string())
}

pub fn detect_auto_tags(
    os: OsKind,
    arch: ArchKind,
    gpus: &[GpuInfo],
    toolchains: &[String],
) -> BTreeSet<CapabilityTag> {
    let mut tags = BTreeSet::new();
    let mut add = |name: &str| {
        if let Ok(t) = CapabilityTag::parse(name) {
            tags.insert(t);
        }
    };
    let has = |bin: &str| toolchains.iter().any(|t| t == bin);

    if os == OsKind::Macos && arch == ArchKind::Aarch64 {
        add("apple-silicon");
    }
    if !gpus.is_empty() {
        add("gpu");
        if gpus.iter().any(|g| g.vendor.eq_ignore_ascii_case("nvidia")) {
            add("cuda");
        }
        if gpus.iter().any(|g| g.vendor.eq_ignore_ascii_case("apple")) {
            add("metal");
        }
    }
    if has("xcodebuild") {
        add("xcode");
    }
    if has("docker") {
        add("docker");
    }
    if has("podman") {
        add("podman");
    }
    if has("ollama") {
        add("ollama");
    }
    if has("bazel") || has("bazelisk") {
        add("bazel");
    }
    if has("buck2") {
        add("buck2");
    }
    if has("nvcc") {
        add("cuda");
    }
    if has("nix") {
        add("nix");
    }
    if has("cargo") && has("rustc") {
        add("rust");
    }
    if has("bun") {
        add("bun");
    }
    if has("vp") {
        add("vp");
    }
    if has("zig") {
        add("zig");
    }
    if has("go") {
        add("go");
    }
    if has("cl") || has("cl.exe") {
        add("msvc");
    }
    for shell in ["sh", "bash", "zsh", "pwsh", "powershell", "cmd"] {
        if has(shell) {
            add(&format!("shell:{shell}"));
        }
    }
    tags
}

pub fn auto_tags_for_this_host() -> BTreeSet<CapabilityTag> {
    let os = OsKind::current();
    let arch = ArchKind::current();
    let gpus = detect_gpus(os, arch);
    let toolchains = detect_toolchains();
    detect_auto_tags(os, arch, &gpus, &toolchains)
}

pub fn detect_capabilities(opts: &AgentOptions) -> NodeCapabilities {
    let hostname = detect_hostname();
    let os = OsKind::current();
    let arch = ArchKind::current();
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    let (total_memory_mb, _) = detect_memory_mb();
    let gpus = detect_gpus(os, arch);
    let toolchains = detect_toolchains();

    let mut tags = detect_auto_tags(os, arch, &gpus, &toolchains);
    for tag in &opts.tags {
        tags.insert(tag.clone());
    }
    if let Ok(cfg) = Config::load()
        && let Some(agent_cfg) = cfg.agent
    {
        for tag in agent_cfg.tags {
            tags.insert(tag);
        }
    }
    if opts.storage.is_some()
        && let Ok(t) = CapabilityTag::parse("storage")
    {
        tags.insert(t);
    }
    if opts.relay.is_some()
        && let Ok(t) = CapabilityTag::parse("relay")
    {
        tags.insert(t);
    }

    let committed_cores = opts
        .max_cores
        .filter(|&c| c > 0)
        .map(|c| c.min(cpu_cores.max(1)));
    let committed_memory_mb = opts
        .max_memory_gb
        .filter(|&g| g > 0)
        .map(|g| g.saturating_mul(1024).min(total_memory_mb.max(1)));
    let min_free_ram_mb = opts
        .min_free_ram_gb
        .filter(|&g| g > 0)
        .map(|g| g.saturating_mul(1024));
    let max_load_ratio = opts
        .max_load_ratio
        .filter(|r| r.is_finite() && *r > 0.0);

    NodeCapabilities {
        node_id: opts.node_id.clone(),
        hostname,
        os,
        arch,
        cpu_cores,
        total_memory_mb,
        gpus,
        toolchains,
        tags,
        properties: BTreeMap::new(),
        max_concurrency: opts.max_concurrency.max(1),
        protocol_version: PROTOCOL_VERSION,
        committed_cores,
        committed_memory_mb,
        min_free_ram_mb,
        max_load_ratio,
        low_priority: opts.low_priority,
        storage: opts.storage.clone(),
        relay: opts.relay.clone(),
    }
}

pub fn collect_telemetry(
    state: &ServerState,
    state_dir: &Path,
    active_jobs: u32,
    started_at: Instant,
) -> NodeTelemetry {
    let (_, free_memory_mb) = detect_memory_mb();
    NodeTelemetry {
        load_avg_1m: detect_load_avg_1m(),
        free_memory_mb,
        disk_free_gb: detect_disk_free_gb(state_dir),
        active_jobs,
        warm_workspaces: state.warm_workspaces(),
        uptime_secs: started_at.elapsed().as_secs(),
    }
}

pub fn build_mesh_ws_url(host: &HostConfig, path: &str) -> Result<String> {
    let base = host.ws_url()?;
    let trimmed = base.strip_suffix("/ws").unwrap_or(&base);
    let trimmed = trimmed.trim_end_matches('/');
    Ok(format!("{trimmed}{path}"))
}

fn build_authed_ws_request(
    host: &HostConfig,
    url: &str,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>> {
    let mut req = url
        .into_client_request()
        .with_context(|| format!("invalid WebSocket URL {url:?}"))?;
    if let Some(token) = host.resolved_token() {
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {token}"))?,
        );
    }
    if let Some(id) = &host.cf_access_client_id {
        req.headers_mut()
            .insert("CF-Access-Client-Id", HeaderValue::from_str(id)?);
    }
    if let Some(secret) = &host.cf_access_client_secret {
        req.headers_mut()
            .insert("CF-Access-Client-Secret", HeaderValue::from_str(secret)?);
    }
    Ok(req)
}

/// Run the outbound mesh agent daemon until Ctrl-C / shutdown signal.
pub async fn run_agent_forever(opts: AgentOptions) -> Result<()> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctrl_c = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });
    let res = run_agent(opts, shutdown_rx).await;
    ctrl_c.abort();
    res
}

pub async fn run_agent(opts: AgentOptions, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
    let limits = JobResourceLimits {
        max_cores: opts.max_cores.filter(|&c| c > 0),
        max_memory_mb: opts
            .max_memory_gb
            .filter(|&g| g > 0)
            .map(|g| g.saturating_mul(1024)),
        low_priority: opts.low_priority,
    };
    let state = ServerState::open_for_agent_with_limits(
        &opts.state_dir,
        opts.docker_image.clone(),
        limits,
    )?;
    let capabilities = detect_capabilities(&opts);
    let active_jobs = opts
        .shared_active_jobs
        .clone()
        .unwrap_or_else(|| Arc::new(AtomicU32::new(0)));
    let heartbeat_wake = opts
        .heartbeat_wake
        .clone()
        .unwrap_or_else(|| Arc::new(tokio::sync::Notify::new()));
    let started_at = Instant::now();
    let agent_url = build_mesh_ws_url(&opts.host, "/mesh/agent")?;

    let tag_list: Vec<&str> = capabilities.tags.iter().map(|t| t.as_str()).collect();
    eprintln!(
        "cloudbuild daemon {:?} starting ({}/{}, {} cores, {} MiB RAM, tags=[{}], hub={})",
        capabilities.node_id.as_str(),
        capabilities.os,
        capabilities.arch,
        capabilities.cpu_cores,
        capabilities.total_memory_mb,
        tag_list.join(","),
        agent_url
    );

    let mut backoff = Duration::from_secs(1);

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let req = build_authed_ws_request(&opts.host, &agent_url)?;
        match connect_async(req).await {
            Ok((ws, _)) => {
                backoff = Duration::from_secs(1);
                info!(node = %capabilities.node_id, url = %agent_url, "connected to mesh hub");
                if let Err(err) = run_control_loop(
                    ws,
                    &opts,
                    &capabilities,
                    Arc::clone(&state),
                    Arc::clone(&active_jobs),
                    Arc::clone(&heartbeat_wake),
                    started_at,
                    &mut shutdown_rx,
                )
                .await
                {
                    warn!(?err, "mesh control connection ended");
                    eprintln!("cloudbuild daemon: control connection dropped: {err:#}");
                }
            }
            Err(err) => {
                warn!(?err, ?backoff, "failed to connect to mesh hub");
                eprintln!(
                    "cloudbuild daemon: connect failed ({err}); retrying in {}s...",
                    backoff.as_secs()
                );
            }
        }

        if *shutdown_rx.borrow() {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }

    eprintln!(
        "cloudbuild daemon {:?} stopped.",
        capabilities.node_id.as_str()
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_control_loop(
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    opts: &AgentOptions,
    initial_capabilities: &NodeCapabilities,
    state: Arc<ServerState>,
    active_jobs: Arc<AtomicU32>,
    heartbeat_wake: Arc<tokio::sync::Notify>,
    started_at: Instant,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut sink, mut stream) = ws.split();
    let mut capabilities = initial_capabilities.clone();
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<String>(32);

    let register = MeshAgentMessage::Register {
        capabilities: capabilities.clone(),
        telemetry: collect_telemetry(
            &state,
            &opts.state_dir,
            active_jobs.load(Ordering::SeqCst),
            started_at,
        ),
    };
    sink.send(Message::Text(serde_json::to_string(&register)?.into()))
        .await
        .context("sending mesh register frame")?;

    let mut heartbeat_ms: u64 = 5_000;
    let mut ticker = tokio::time::interval(Duration::from_millis(heartbeat_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            Some(outbound) = out_rx.recv() => {
                sink.send(Message::Text(outbound.into()))
                    .await
                    .context("sending outbound mesh control frame")?;
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = sink.send(Message::Close(None)).await;
                    return Ok(());
                }
            }
            _ = heartbeat_wake.notified() => {
                let telemetry = collect_telemetry(
                    &state,
                    &opts.state_dir,
                    active_jobs.load(Ordering::SeqCst),
                    started_at,
                );
                let hb = MeshAgentMessage::Heartbeat { telemetry };
                sink.send(Message::Text(serde_json::to_string(&hb)?.into()))
                    .await
                    .context("sending immediate job-change heartbeat")?;
            }
            _ = ticker.tick() => {
                let telemetry = collect_telemetry(
                    &state,
                    &opts.state_dir,
                    active_jobs.load(Ordering::SeqCst),
                    started_at,
                );
                // Hot-reload declared capability tags from ~/.config/cloudbuild/config.toml
                // so `cloudbuild tags add|rm` takes effect live without restarting the daemon.
                let mut refreshed_tags = detect_auto_tags(
                    capabilities.os,
                    capabilities.arch,
                    &capabilities.gpus,
                    &capabilities.toolchains,
                );
                for t in &opts.tags {
                    refreshed_tags.insert(t.clone());
                }
                if let Ok(cfg) = Config::load()
                    && let Some(agent_cfg) = cfg.agent
                {
                    for t in agent_cfg.tags {
                        refreshed_tags.insert(t);
                    }
                }
                if refreshed_tags != capabilities.tags {
                    capabilities.tags = refreshed_tags;
                    let update = MeshAgentMessage::Register {
                        capabilities: capabilities.clone(),
                        telemetry,
                    };
                    sink.send(Message::Text(serde_json::to_string(&update)?.into()))
                        .await
                        .context("sending live capability update")?;
                } else {
                    let hb = MeshAgentMessage::Heartbeat { telemetry };
                    sink.send(Message::Text(serde_json::to_string(&hb)?.into()))
                        .await
                        .context("sending mesh heartbeat")?;
                }
            }
            maybe_msg = stream.next() => {
                let Some(msg_res) = maybe_msg else {
                    return Err(anyhow!("hub closed control WebSocket"));
                };
                let msg = msg_res.context("reading control WebSocket")?;
                match msg {
                    Message::Text(text) => {
                        let parsed: MeshHubMessage = match serde_json::from_str(text.as_str()) {
                            Ok(m) => m,
                            Err(err) => {
                                warn!(?err, "ignoring malformed hub control message");
                                continue;
                            }
                        };
                        match parsed {
                            MeshHubMessage::Registered { node_id, heartbeat_interval_ms } => {
                                eprintln!(
                                    "cloudbuild daemon: registered as {:?} (heartbeat {}ms)",
                                    node_id.as_str(),
                                    heartbeat_interval_ms
                                );
                                if heartbeat_interval_ms >= 1000 && heartbeat_interval_ms != heartbeat_ms {
                                    heartbeat_ms = heartbeat_interval_ms;
                                    ticker = tokio::time::interval(Duration::from_millis(heartbeat_ms));
                                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                                }
                            }
                            MeshHubMessage::AcceptSession { session_id, workspace_id } => {
                                let host = opts.host.clone();
                                let state_cloned = Arc::clone(&state);
                                let jobs_cloned = Arc::clone(&active_jobs);
                                let wake_cloned = Arc::clone(&heartbeat_wake);
                                eprintln!(
                                    "cloudbuild daemon: accepting session {session_id} for workspace {workspace_id}"
                                );
                                tokio::spawn(async move {
                                    let _guard = ActiveJobGuard::enter(jobs_cloned, wake_cloned);
                                    if let Err(err) = handle_session_tunnel(&host, &session_id, state_cloned).await {
                                        eprintln!("cloudbuild daemon: session {session_id} failed: {err:#}");
                                    }
                                });
                            }
                            MeshHubMessage::Probe { probe_id, probes } => {
                                let tx = out_tx.clone();
                                let node_tags = capabilities.tags.clone();
                                tokio::spawn(async move {
                                    let results = run_capability_probes(&probes, &node_tags).await;
                                    let reply = MeshAgentMessage::ProbeResult { probe_id, results };
                                    if let Ok(json) = serde_json::to_string(&reply) {
                                        let _ = tx.send(json).await;
                                    }
                                });
                            }
                            MeshHubMessage::Ping { ts } => {
                                let pong = MeshAgentMessage::Pong { ts };
                                let _ = sink
                                    .send(Message::Text(serde_json::to_string(&pong)?.into()))
                                    .await;
                            }
                            MeshHubMessage::Error { message } => {
                                bail!("mesh hub rejected agent: {message}");
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        let _ = sink.send(Message::Pong(payload)).await;
                    }
                    Message::Close(_) => {
                        return Err(anyhow!("hub sent Close frame"));
                    }
                    Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                }
            }
        }
    }
}

async fn handle_session_tunnel(
    host: &HostConfig,
    session_id: &str,
    state: Arc<ServerState>,
) -> Result<()> {
    let url = build_mesh_ws_url(host, &format!("/mesh/session/{session_id}"))?;
    let req = build_authed_ws_request(host, &url)?;
    let (ws, _) = connect_async(req)
        .await
        .with_context(|| format!("dialing mesh session tunnel {url}"))?;
    server::handle_tungstenite_socket(ws, state).await;
    Ok(())
}

// --- Native daemon installer (launchd on macOS, systemd --user on Linux) ---

pub struct AgentServiceInstallOptions {
    pub host_name: Option<String>,
    pub node_id: NodeId,
    pub tags: Vec<CapabilityTag>,
    pub state_dir: PathBuf,
    pub docker_image: Option<String>,
    pub max_concurrency: u32,
}

fn agent_cli_args(opts: &AgentServiceInstallOptions) -> Vec<String> {
    let mut args = vec!["daemon".to_string(), "run".to_string()];
    if let Some(host) = &opts.host_name {
        args.push("--host".to_string());
        args.push(host.clone());
    }
    args
}

pub fn install_agent_service(opts: &AgentServiceInstallOptions) -> Result<PathBuf> {
    let exe = std::env::current_exe().context("locating current cloudbuild binary")?;
    let args = agent_cli_args(opts);

    if cfg!(target_os = "macos") {
        install_launchd_service(&exe, &args)
    } else if cfg!(target_os = "linux") {
        install_systemd_user_service(&exe, &args)
    } else if cfg!(target_os = "windows") {
        install_windows_scheduled_task(&exe, &args)
    } else {
        bail!(
            "automatic daemon installation is supported on macOS, Linux, and Windows; run `cloudbuild daemon run` under your OS service manager"
        )
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ServiceStatusInfo {
    pub manager: &'static str,
    pub installed: bool,
    pub running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_path: Option<String>,
    pub summary: String,
}

#[cfg(target_os = "macos")]
const MENUBAR_SWIFT_SOURCE: &str = include_str!("../../../apps/menubar/CloudBuildMenuBar.swift");

/// Compiles and installs the native macOS Menu Bar companion app
/// (`~/Applications/CloudBuild.app`) and its `launchd` LaunchAgent
/// (`dev.cloudbuild.menubar`).
#[cfg(target_os = "macos")]
pub fn install_macos_menubar() -> Result<PathBuf> {
    let home = home_dir()?;
    let apps_dir = home.join("Applications");
    let app_dir = apps_dir.join("CloudBuild.app");
    let staging_app = apps_dir.join(format!("CloudBuild.app.new.{}", std::process::id()));
    let staging_macos_dir = staging_app.join("Contents").join("MacOS");
    let staging_bin = staging_macos_dir.join("CloudBuildMenuBar");
    let staging_info_plist = staging_app.join("Contents").join("Info.plist");
    let bin_path = app_dir.join("Contents").join("MacOS").join("CloudBuildMenuBar");
    let launch_agents_dir = home.join("Library").join("LaunchAgents");
    let agent_plist_path = launch_agents_dir.join("dev.cloudbuild.menubar.plist");

    let _ = fs::remove_dir_all(&staging_app);
    fs::create_dir_all(&staging_macos_dir)
        .with_context(|| format!("creating {}", staging_macos_dir.display()))?;
    fs::create_dir_all(&launch_agents_dir)
        .with_context(|| format!("creating {}", launch_agents_dir.display()))?;

    let src_path = std::env::temp_dir().join(format!(
        "cloudbuild-menubar-{}.swift",
        std::process::id()
    ));
    fs::write(&src_path, MENUBAR_SWIFT_SOURCE)
        .with_context(|| format!("writing {}", src_path.display()))?;

    let compile_out = StdCommand::new("swiftc")
        .args([
            "-O",
            "-framework",
            "AppKit",
            "-framework",
            "Foundation",
        ])
        .arg(&src_path)
        .arg("-o")
        .arg(&staging_bin)
        .output();
    let _ = fs::remove_file(&src_path);

    let compile_out = compile_out.context("running `swiftc` to compile CloudBuild Menu Bar")?;
    if !compile_out.status.success() {
        let _ = fs::remove_dir_all(&staging_app);
        let stderr = String::from_utf8_lossy(&compile_out.stderr);
        bail!("swiftc failed compiling CloudBuild Menu Bar: {}", stderr.trim());
    }

    let info_plist = r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>CFBundleExecutable</key>
    <string>CloudBuildMenuBar</string>
    <key>CFBundleIdentifier</key>
    <string>dev.cloudbuild.menubar</string>
    <key>CFBundleName</key>
    <string>CloudBuild</string>
    <key>CFBundlePackageType</key>
    <string>APPL</string>
    <key>CFBundleShortVersionString</key>
    <string>0.1.0</string>
    <key>LSMinimumSystemVersion</key>
    <string>13.0</string>
    <key>LSUIElement</key>
    <true/>
    <key>NSAppTransportSecurity</key>
    <dict>
        <key>NSAllowsLocalNetworking</key>
        <true/>
    </dict>
    <key>NSHighResolutionCapable</key>
    <true/>
</dict>
</plist>
"#;
    fs::write(&staging_info_plist, info_plist)
        .with_context(|| format!("writing {}", staging_info_plist.display()))?;

    // Sign the fresh staging .app bundle BEFORE swapping it into ~/Applications so
    // macOS AMFI never serves a stale vnode CDHash for an overwritten Mach-O binary.
    let sign_out = StdCommand::new("codesign")
        .args(["--force", "--deep", "--sign", "-"])
        .arg(&staging_app)
        .output();
    if let Ok(o) = sign_out
        && !o.status.success()
    {
        let _ = fs::remove_dir_all(&staging_app);
        let stderr = String::from_utf8_lossy(&o.stderr);
        bail!("codesign failed for CloudBuild.app: {}", stderr.trim());
    }

    if let Ok(uid) = current_uid() {
        let _ = StdCommand::new("launchctl")
            .args(["bootout", &format!("gui/{uid}/dev.cloudbuild.menubar")])
            .output();
    }

    if app_dir.exists() {
        fs::remove_dir_all(&app_dir)
            .with_context(|| format!("removing previous {}", app_dir.display()))?;
    }
    fs::rename(&staging_app, &app_dir).with_context(|| {
        format!(
            "installing {} -> {}",
            staging_app.display(),
            app_dir.display()
        )
    })?;

    let agent_plist = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>dev.cloudbuild.menubar</string>
    <key>ProgramArguments</key>
    <array>
        <string>{}</string>
    </array>
    <key>LimitLoadToSessionType</key>
    <string>Aqua</string>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
</dict>
</plist>
"#,
        xml_escape(&bin_path.display().to_string()),
    );
    fs::write(&agent_plist_path, agent_plist)
        .with_context(|| format!("writing {}", agent_plist_path.display()))?;

    if let Ok(uid) = current_uid() {
        let domain = format!("gui/{uid}");
        let _ = StdCommand::new("launchctl")
            .args(["bootstrap", &domain, &agent_plist_path.display().to_string()])
            .output();
        let _ = StdCommand::new("launchctl")
            .args(["kickstart", "-k", &format!("{domain}/dev.cloudbuild.menubar")])
            .output();
    }

    Ok(app_dir)
}

#[cfg(not(target_os = "macos"))]
pub fn install_macos_menubar() -> Result<PathBuf> {
    bail!("CloudBuild Menu Bar is only supported on macOS")
}

#[cfg(target_os = "macos")]
pub fn uninstall_macos_menubar() -> Result<bool> {
    let home = home_dir()?;
    let agent_plist = home
        .join("Library")
        .join("LaunchAgents")
        .join("dev.cloudbuild.menubar.plist");
    if let Ok(uid) = current_uid() {
        let _ = StdCommand::new("launchctl")
            .args([
                "bootout",
                &format!("gui/{uid}"),
                &agent_plist.display().to_string(),
            ])
            .output();
    }
    let existed = agent_plist.exists();
    if existed {
        let _ = fs::remove_file(&agent_plist);
    }
    Ok(existed)
}

#[cfg(not(target_os = "macos"))]
pub fn uninstall_macos_menubar() -> Result<bool> {
    Ok(false)
}

#[cfg(target_os = "linux")]
fn linux_tray_unit_path() -> Result<PathBuf> {
    let home = home_dir()?;
    Ok(home
        .join(".config")
        .join("systemd")
        .join("user")
        .join("cloudbuild-tray.service"))
}

#[cfg(target_os = "linux")]
pub fn install_linux_tray() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("locating current cloudbuild binary")?;
    let unit_path = linux_tray_unit_path()?;
    if let Some(parent) = unit_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }

    let unit = format!(
        "[Unit]\n\
         Description=CloudBuild Desktop Tray\n\
         After=graphical-session.target cloudbuild-agent.service\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={} daemon tray\n\
         Restart=on-failure\n\
         RestartSec=5\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe.display(),
    );
    fs::write(&unit_path, unit)
        .with_context(|| format!("writing {}", unit_path.display()))?;

    let mut reload = StdCommand::new("systemctl");
    reload.args(["--user", "daemon-reload"]);
    apply_linux_user_bus_env(&mut reload);
    let _ = reload.output();

    let mut enable = StdCommand::new("systemctl");
    enable.args(["--user", "enable", "cloudbuild-tray.service"]);
    apply_linux_user_bus_env(&mut enable);
    let _ = enable.output();

    // Only start immediately if a session D-Bus socket exists (desktop session active).
    if has_linux_session_bus() {
        let mut restart = StdCommand::new("systemctl");
        restart.args(["--user", "restart", "cloudbuild-tray.service"]);
        apply_linux_user_bus_env(&mut restart);
        let out = restart.output().context("starting cloudbuild-tray.service")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            bail!("systemctl --user restart cloudbuild-tray.service failed: {}", stderr.trim());
        }
    }

    Ok(unit_path)
}

#[cfg(not(target_os = "linux"))]
pub fn install_linux_tray() -> Result<PathBuf> {
    bail!("Linux systemd tray is only supported on Linux")
}

#[cfg(target_os = "linux")]
pub fn uninstall_linux_tray() -> Result<bool> {
    let unit = linux_tray_unit_path()?;
    let mut cmd = StdCommand::new("systemctl");
    cmd.args(["--user", "disable", "--now", "cloudbuild-tray.service"]);
    apply_linux_user_bus_env(&mut cmd);
    let _ = cmd.output();
    let existed = unit.exists();
    if existed {
        let _ = fs::remove_file(&unit);
    }
    Ok(existed)
}

#[cfg(not(target_os = "linux"))]
pub fn uninstall_linux_tray() -> Result<bool> {
    Ok(false)
}

#[cfg(target_os = "linux")]
fn linux_runtime_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("XDG_RUNTIME_DIR")
        && !dir.is_empty()
    {
        return Some(PathBuf::from(dir));
    }
    current_uid()
        .ok()
        .map(|uid| PathBuf::from(format!("/run/user/{uid}")))
        .filter(|p| p.is_dir())
}

#[cfg(target_os = "linux")]
fn has_linux_session_bus() -> bool {
    if let Ok(addr) = std::env::var("DBUS_SESSION_BUS_ADDRESS")
        && !addr.is_empty()
    {
        return true;
    }
    linux_runtime_dir()
        .map(|d| d.join("bus").exists())
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn apply_linux_user_bus_env(cmd: &mut StdCommand) {
    if let Some(dir) = linux_runtime_dir() {
        if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
            cmd.env("XDG_RUNTIME_DIR", &dir);
        }
        let bus = dir.join("bus");
        if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() && bus.exists() {
            cmd.env("DBUS_SESSION_BUS_ADDRESS", format!("unix:path={}", bus.display()));
        }
    }
}

pub fn uninstall_agent_service() -> Result<Option<PathBuf>> {
    if cfg!(target_os = "macos") {
        let _ = uninstall_macos_menubar();
        let plist = launchd_plist_path()?;
        if let Ok(uid) = current_uid() {
            let _ = StdCommand::new("launchctl")
                .args([
                    "bootout",
                    &format!("gui/{uid}"),
                    &plist.display().to_string(),
                ])
                .output();
        }
        let existed = plist.exists();
        if existed {
            fs::remove_file(&plist)?;
        }
        Ok(if existed { Some(plist) } else { None })
    } else if cfg!(target_os = "linux") {
        let _ = uninstall_linux_tray();
        let unit = systemd_unit_path()?;
        let _ = StdCommand::new("systemctl")
            .args(["--user", "disable", "--now", "cloudbuild-agent.service"])
            .output();
        let existed = unit.exists();
        if existed {
            fs::remove_file(&unit)?;
        }
        let _ = StdCommand::new("systemctl")
            .args(["--user", "daemon-reload"])
            .output();
        Ok(if existed { Some(unit) } else { None })
    } else if cfg!(target_os = "windows") {
        let _ = StdCommand::new("schtasks")
            .args(["/End", "/TN", "CloudBuildAgent"])
            .output();
        let out = StdCommand::new("schtasks")
            .args(["/Delete", "/TN", "CloudBuildAgent", "/F"])
            .output();
        let existed = out.map(|o| o.status.success()).unwrap_or(false);
        Ok(if existed {
            Some(PathBuf::from("schtasks:CloudBuildAgent"))
        } else {
            None
        })
    } else {
        bail!("daemon uninstall is supported on macOS, Linux, and Windows")
    }
}

pub fn agent_service_status_info() -> Result<ServiceStatusInfo> {
    if cfg!(target_os = "macos") {
        let plist = launchd_plist_path()?;
        let path_str = plist.display().to_string();
        if !plist.exists() {
            return Ok(ServiceStatusInfo {
                manager: "launchd",
                installed: false,
                running: false,
                pid: None,
                service_path: Some(path_str),
                summary: "not installed".to_owned(),
            });
        }
        let out = StdCommand::new("launchctl")
            .args(["list", "dev.cloudbuild.agent"])
            .output();
        match out {
            Ok(o) if o.status.success() => {
                let text = String::from_utf8_lossy(&o.stdout);
                let pid = parse_launchd_pid(&text);
                let running = pid.is_some();
                let summary = match pid {
                    Some(p) => format!("running (launchd, pid {p})"),
                    None => "loaded (launchd, idle)".to_owned(),
                };
                Ok(ServiceStatusInfo {
                    manager: "launchd",
                    installed: true,
                    running,
                    pid,
                    service_path: Some(path_str),
                    summary,
                })
            }
            _ => Ok(ServiceStatusInfo {
                manager: "launchd",
                installed: true,
                running: false,
                pid: None,
                service_path: Some(path_str),
                summary: "installed, not loaded (launchd)".to_owned(),
            }),
        }
    } else if cfg!(target_os = "linux") {
        let unit = systemd_unit_path()?;
        let path_str = unit.display().to_string();
        if !unit.exists() {
            return Ok(ServiceStatusInfo {
                manager: "systemd",
                installed: false,
                running: false,
                pid: None,
                service_path: Some(path_str),
                summary: "not installed".to_owned(),
            });
        }
        let out = StdCommand::new("systemctl")
            .args([
                "--user",
                "show",
                "cloudbuild-agent.service",
                "-p",
                "ActiveState",
                "-p",
                "MainPID",
            ])
            .output()?;
        let text = String::from_utf8_lossy(&out.stdout);
        let mut active = false;
        let mut pid = None;
        for line in text.lines() {
            if let Some(val) = line.strip_prefix("ActiveState=") {
                active = val.trim() == "active";
            } else if let Some(val) = line.strip_prefix("MainPID=")
                && let Ok(p) = val.trim().parse::<u32>()
                && p > 0
            {
                pid = Some(p);
            }
        }
        let summary = if active {
            match pid {
                Some(p) => format!("running (systemd, pid {p})"),
                None => "running (systemd)".to_owned(),
            }
        } else {
            "stopped (systemd)".to_owned()
        };
        Ok(ServiceStatusInfo {
            manager: "systemd",
            installed: true,
            running: active,
            pid,
            service_path: Some(path_str),
            summary,
        })
    } else if cfg!(target_os = "windows") {
        let out = StdCommand::new("schtasks")
            .args(["/Query", "/TN", "CloudBuildAgent", "/FO", "LIST"])
            .output()?;
        if !out.status.success() {
            return Ok(ServiceStatusInfo {
                manager: "task-scheduler",
                installed: false,
                running: false,
                pid: None,
                service_path: None,
                summary: "not installed".to_owned(),
            });
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let running = text.lines().any(|l| {
            let lower = l.to_ascii_lowercase();
            lower.starts_with("status:") && lower.contains("running")
        });
        Ok(ServiceStatusInfo {
            manager: "task-scheduler",
            installed: true,
            running,
            pid: None,
            service_path: Some("schtasks:CloudBuildAgent".to_owned()),
            summary: if running {
                "running (task-scheduler)".to_owned()
            } else {
                "installed, stopped (task-scheduler)".to_owned()
            },
        })
    } else {
        Ok(ServiceStatusInfo {
            manager: "unsupported",
            installed: false,
            running: false,
            pid: None,
            service_path: None,
            summary: "unsupported OS".to_owned(),
        })
    }
}

fn parse_launchd_pid(output: &str) -> Option<u32> {
    for line in output.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("\"PID\"")
            && let Some((_, val)) = rest.split_once('=')
        {
            let digits = val.trim().trim_end_matches(';').trim();
            if let Ok(pid) = digits.parse::<u32>() {
                return Some(pid);
            }
        }
    }
    None
}

fn home_dir() -> Result<PathBuf> {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .context("HOME / USERPROFILE environment variable is not set")?;
    Ok(PathBuf::from(home))
}

fn launchd_plist_path() -> Result<PathBuf> {
    Ok(home_dir()?
        .join("Library")
        .join("LaunchAgents")
        .join("dev.cloudbuild.agent.plist"))
}

fn systemd_unit_path() -> Result<PathBuf> {
    Ok(home_dir()?
        .join(".config")
        .join("systemd")
        .join("user")
        .join("cloudbuild-agent.service"))
}

fn current_uid() -> Result<String> {
    let out = StdCommand::new("id").arg("-u").output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn install_launchd_service(exe: &Path, args: &[String]) -> Result<PathBuf> {
    let home = home_dir()?;
    let plist = launchd_plist_path()?;
    if let Some(parent) = plist.parent() {
        fs::create_dir_all(parent)?;
    }
    let log_dir = home.join("Library").join("Logs");
    fs::create_dir_all(&log_dir)?;

    let mut path_env = std::env::var("PATH").unwrap_or_else(|_| {
        format!(
            "{}/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
            home.display()
        )
    });
    if !path_env.split(':').any(|p| p == "/usr/sbin") {
        path_env.push_str(":/usr/sbin:/sbin");
    }

    let mut program_args = String::new();
    program_args.push_str(&format!(
        "      <string>{}</string>\n",
        xml_escape(&exe.display().to_string())
    ));
    for arg in args {
        program_args.push_str(&format!("      <string>{}</string>\n", xml_escape(arg)));
    }

    let content = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
  <dict>
    <key>Label</key>
    <string>dev.cloudbuild.agent</string>
    <key>ProgramArguments</key>
    <array>
{program_args}    </array>
    <key>EnvironmentVariables</key>
    <dict>
      <key>PATH</key>
      <string>{path}</string>
      <key>HOME</key>
      <string>{home}</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{stdout}</string>
    <key>StandardErrorPath</key>
    <string>{stderr}</string>
  </dict>
</plist>
"#,
        path = xml_escape(&path_env),
        home = xml_escape(&home.display().to_string()),
        stdout = xml_escape(
            &log_dir
                .join("cloudbuild-agent.out.log")
                .display()
                .to_string()
        ),
        stderr = xml_escape(
            &log_dir
                .join("cloudbuild-agent.err.log")
                .display()
                .to_string()
        ),
    );
    fs::write(&plist, content)?;

    let uid = current_uid()?;
    let domain = format!("gui/{uid}");
    let _ = StdCommand::new("launchctl")
        .args(["bootout", &domain, &plist.display().to_string()])
        .output();
    let status = StdCommand::new("launchctl")
        .args(["bootstrap", &domain, &plist.display().to_string()])
        .output()
        .context("running launchctl bootstrap")?;
    if !status.status.success() {
        let stderr = String::from_utf8_lossy(&status.stderr);
        bail!(
            "launchctl bootstrap failed ({}): {}",
            status.status,
            stderr.trim()
        );
    }
    Ok(plist)
}

fn install_systemd_user_service(exe: &Path, args: &[String]) -> Result<PathBuf> {
    let unit = systemd_unit_path()?;
    if let Some(parent) = unit.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut exec_parts = vec![shell_quote(&exe.display().to_string())];
    for arg in args {
        exec_parts.push(shell_quote(arg));
    }
    let exec_start = exec_parts.join(" ");
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());

    let content = format!(
        r#"[Unit]
Description=CloudBuild Mesh Daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart={exec_start}
Environment="PATH={path_env}"
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
"#
    );
    fs::write(&unit, content)?;

    let _ = StdCommand::new("systemctl")
        .args(["--user", "daemon-reload"])
        .status();
    let status = StdCommand::new("systemctl")
        .args(["--user", "enable", "--now", "cloudbuild-agent.service"])
        .status()
        .context("running systemctl --user enable --now")?;
    if !status.success() {
        bail!("systemctl enable --now failed with {status}");
    }
    let _ = StdCommand::new("systemctl")
        .args(["--user", "restart", "cloudbuild-agent.service"])
        .status();
    Ok(unit)
}

fn install_windows_scheduled_task(exe: &Path, args: &[String]) -> Result<PathBuf> {
    let exe_str = exe.display().to_string().replace('\'', "''");
    let args_str = args.join(" ").replace('\'', "''");
    let ps_script = format!(
        "$a = New-ScheduledTaskAction -Execute '{exe_str}' -Argument '{args_str}'; \
         $t = New-ScheduledTaskTrigger -AtStartup; \
         $p = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType S4U -RunLevel Limited; \
         $s = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries \
              -ExecutionTimeLimit (New-TimeSpan -Seconds 0) -RestartCount 999 \
              -RestartInterval (New-TimeSpan -Minutes 1) -StartWhenAvailable; \
         Register-ScheduledTask -TaskName 'CloudBuildAgent' -Action $a -Trigger $t -Principal $p -Settings $s -Force | Out-Null; \
         Start-ScheduledTask -TaskName 'CloudBuildAgent'"
    );
    let status = StdCommand::new("powershell")
        .args([
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-Command",
            &ps_script,
        ])
        .status()
        .context("running powershell Register-ScheduledTask")?;
    if !status.success() {
        bail!("Register-ScheduledTask failed with {status}");
    }
    Ok(PathBuf::from("schtasks:CloudBuildAgent"))
}

fn shell_quote(s: &str) -> String {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/' | ':' | '='))
    {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

// --- Cross-platform hardware / telemetry probes ---

fn detect_memory_mb() -> (u64, u64) {
    if cfg!(target_os = "linux")
        && let Ok(meminfo) = fs::read_to_string("/proc/meminfo")
    {
        let mut total_kb = 0u64;
        let mut avail_kb = 0u64;
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                total_kb = parse_first_u64(rest).unwrap_or(0);
            } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                avail_kb = parse_first_u64(rest).unwrap_or(0);
            }
        }
        return (total_kb / 1024, avail_kb / 1024);
    }

    if cfg!(target_os = "macos") {
        let total_bytes = StdCommand::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .trim()
                    .parse::<u64>()
                    .ok()
            })
            .unwrap_or(0);
        let total_mb = total_bytes / (1024 * 1024);

        let free_mb = StdCommand::new("/usr/bin/vm_stat")
            .output()
            .ok()
            .map(|o| parse_macos_vm_stat_free_mb(&String::from_utf8_lossy(&o.stdout)))
            .unwrap_or(total_mb / 2);
        return (total_mb, free_mb.min(total_mb));
    }

    (0, 0)
}

fn parse_macos_vm_stat_free_mb(text: &str) -> u64 {
    let mut page_size = 16_384u64;
    let mut free_pages = 0u64;
    for line in text.lines() {
        if let Some(idx) = line.find("page size of ") {
            let after = &line[idx + "page size of ".len()..];
            if let Some(ps) = parse_first_u64(after) {
                page_size = ps;
            }
        } else if (line.starts_with("Pages free:")
            || line.starts_with("Pages inactive:")
            || line.starts_with("Pages speculative:")
            || line.starts_with("Pages purgeable:"))
            && let Some((_, val)) = line.split_once(':')
        {
            free_pages += parse_first_u64(val).unwrap_or(0);
        }
    }
    (free_pages.saturating_mul(page_size)) / (1024 * 1024)
}

fn detect_load_avg_1m() -> f32 {
    if cfg!(target_os = "linux")
        && let Ok(text) = fs::read_to_string("/proc/loadavg")
        && let Some(first) = text.split_whitespace().next()
        && let Ok(val) = first.parse::<f32>()
    {
        return val;
    }

    if cfg!(target_os = "macos")
        && let Ok(out) = StdCommand::new("/usr/sbin/sysctl")
            .args(["-n", "vm.loadavg"])
            .output()
    {
        let s = String::from_utf8_lossy(&out.stdout);
        for tok in s.split(|c: char| c.is_whitespace() || c == '{' || c == '}') {
            if let Ok(val) = tok.parse::<f32>() {
                return val;
            }
        }
    }
    0.0
}

fn detect_disk_free_gb(path: &Path) -> u64 {
    let Ok(out) = StdCommand::new("df").arg("-Pk").arg(path).output() else {
        return 0;
    };
    if !out.status.success() {
        return 0;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let Some(line) = text.lines().nth(1) else {
        return 0;
    };
    let cols: Vec<&str> = line.split_whitespace().collect();
    // POSIX `df -Pk`: Filesystem 1024-blocks Used Available Capacity Mounted
    cols.get(3)
        .and_then(|s| s.parse::<u64>().ok())
        .map(|kb| kb / (1024 * 1024))
        .unwrap_or(0)
}

fn detect_gpus(os: OsKind, arch: ArchKind) -> Vec<GpuInfo> {
    let mut gpus = Vec::new();

    // Probe NVIDIA GPUs via nvidia-smi when available.
    if let Ok(out) = StdCommand::new("nvidia-smi")
        .args([
            "--query-gpu=name,memory.total",
            "--format=csv,noheader,nounits",
        ])
        .output()
        && out.status.success()
    {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let parts: Vec<&str> = line.split(',').map(|s| s.trim()).collect();
            if let Some(model) = parts.first().filter(|s| !s.is_empty()) {
                let vram_mb = parts.get(1).and_then(|s| s.parse::<u64>().ok());
                gpus.push(GpuInfo {
                    vendor: "nvidia".to_string(),
                    model: (*model).to_string(),
                    vram_mb,
                });
            }
        }
    }

    // On Apple Silicon macOS, expose the integrated Metal GPU cleanly without slow system_profiler.
    if gpus.is_empty()
        && os == OsKind::Macos
        && arch == ArchKind::Aarch64
        && let Ok(out) = StdCommand::new("/usr/sbin/sysctl")
            .args(["-n", "machdep.cpu.brand_string"])
            .output()
        && out.status.success()
    {
        let brand = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !brand.is_empty() {
            gpus.push(GpuInfo {
                vendor: "apple".to_string(),
                model: brand,
                vram_mb: None,
            });
        }
    }

    gpus
}

fn augmented_probe_path_dirs() -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).collect())
        .unwrap_or_default();
    let mut push_unique = |p: PathBuf| {
        if !dirs.contains(&p) && p.is_dir() {
            dirs.push(p);
        }
    };
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        let h = PathBuf::from(&home);
        push_unique(h.join(".local/bin"));
        push_unique(h.join(".cargo/bin"));
        push_unique(h.join(".bun/bin"));
    }
    if cfg!(not(windows)) {
        for p in ["/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"] {
            push_unique(PathBuf::from(p));
        }
    }
    dirs
}

fn augmented_probe_path_os() -> std::ffi::OsString {
    std::env::join_paths(augmented_probe_path_dirs()).unwrap_or_default()
}

fn find_bin_in_dirs(bin: &str, dirs: &[PathBuf]) -> Option<PathBuf> {
    let trimmed = bin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let as_path = Path::new(trimmed);
    if as_path.components().count() > 1 {
        return as_path.is_file().then(|| as_path.to_path_buf());
    }
    for dir in dirs {
        let cand = dir.join(trimmed);
        if cand.is_file() {
            return Some(cand);
        }
        if cfg!(windows) {
            for ext in ["exe", "cmd", "bat"] {
                let with_ext = dir.join(format!("{trimmed}.{ext}"));
                if with_ext.is_file() {
                    return Some(with_ext);
                }
            }
        }
    }
    None
}

async fn run_capability_probes(
    probes: &[CapabilityProbe],
    node_tags: &BTreeSet<CapabilityTag>,
) -> Vec<ProbeOutcome> {
    let mut out = Vec::with_capacity(probes.len().min(16));
    let dirs = augmented_probe_path_dirs();
    let path_env = augmented_probe_path_os();

    for probe in probes.iter().take(16) {
        let started = Instant::now();
        let timeout_ms = probe.timeout_ms.unwrap_or(4_000).clamp(250, 10_000);
        let outcome = run_single_probe(probe, node_tags, &dirs, &path_env, timeout_ms).await;
        out.push(ProbeOutcome {
            duration_ms: started.elapsed().as_millis() as u64,
            ..outcome
        });
    }
    out
}

async fn run_single_probe(
    probe: &CapabilityProbe,
    node_tags: &BTreeSet<CapabilityTag>,
    dirs: &[PathBuf],
    path_env: &std::ffi::OsStr,
    timeout_ms: u64,
) -> ProbeOutcome {
    let fail = |reason: String| ProbeOutcome {
        name: probe.name.clone(),
        matched: false,
        value: None,
        version: None,
        reason: Some(reason),
        duration_ms: 0,
    };

    match &probe.kind {
        CapabilityProbeKind::Which { bin } => {
            if let Some(found) = find_bin_in_dirs(bin, dirs) {
                ProbeOutcome {
                    name: probe.name.clone(),
                    matched: true,
                    value: Some(found.display().to_string()),
                    version: None,
                    reason: None,
                    duration_ms: 0,
                }
            } else {
                fail(format!("binary {bin:?} not found on PATH"))
            }
        }
        CapabilityProbeKind::File { path } => {
            if Path::new(path).exists() {
                ProbeOutcome {
                    name: probe.name.clone(),
                    matched: true,
                    value: Some(path.clone()),
                    version: None,
                    reason: None,
                    duration_ms: 0,
                }
            } else {
                fail(format!("path {path:?} not found"))
            }
        }
        CapabilityProbeKind::Command { bin, args } => {
            let Some(resolved) = find_bin_in_dirs(bin, dirs) else {
                return fail(format!("binary {bin:?} not found on PATH"));
            };
            run_probe_process(&probe.name, &resolved, args, path_env, timeout_ms).await
        }
        CapabilityProbeKind::Shell { shell, script } => {
            let shell_norm = shell.trim().to_ascii_lowercase();
            let req_tag = format!("shell:{shell_norm}");
            let has_shell_tag = node_tags.iter().any(|t| t.as_str() == req_tag);
            let Some(resolved) = find_bin_in_dirs(&shell_norm, dirs) else {
                return fail(format!("missing prerequisite {req_tag}"));
            };
            if !has_shell_tag
                && !matches!(
                    shell_norm.as_str(),
                    "sh" | "bash" | "zsh" | "pwsh" | "powershell" | "cmd"
                )
            {
                return fail(format!("unsupported probe shell {shell_norm:?}"));
            }
            let args: Vec<String> = match shell_norm.as_str() {
                "sh" | "bash" | "zsh" => vec!["-c".to_owned(), script.clone()],
                "pwsh" | "powershell" => vec![
                    "-NoProfile".to_owned(),
                    "-NonInteractive".to_owned(),
                    "-Command".to_owned(),
                    script.clone(),
                ],
                "cmd" => vec!["/C".to_owned(), script.clone()],
                _ => return fail(format!("unsupported probe shell {shell_norm:?}")),
            };
            run_probe_process(&probe.name, &resolved, &args, path_env, timeout_ms).await
        }
    }
}

async fn run_probe_process(
    name: &CapabilityTag,
    program: &Path,
    args: &[String],
    path_env: &std::ffi::OsStr,
    timeout_ms: u64,
) -> ProbeOutcome {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .env("PATH", path_env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let fut = cmd.output();
    match tokio::time::timeout(Duration::from_millis(timeout_ms), fut).await {
        Ok(Ok(output)) => {
            if !output.status.success() {
                let stderr_line = String::from_utf8_lossy(&output.stderr)
                    .lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .map(|l| l.chars().take(120).collect::<String>());
                let code = output.status.code().unwrap_or(1);
                let reason = match stderr_line {
                    Some(msg) => format!("exit {code}: {msg}"),
                    None => format!("exit {code}"),
                };
                return ProbeOutcome {
                    name: name.clone(),
                    matched: false,
                    value: None,
                    version: None,
                    reason: Some(reason),
                    duration_ms: 0,
                };
            }
            let combined = {
                let s = String::from_utf8_lossy(&output.stdout);
                if s.trim().is_empty() {
                    String::from_utf8_lossy(&output.stderr).into_owned()
                } else {
                    s.into_owned()
                }
            };
            let first_line = combined
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .map(|l| l.chars().take(128).collect::<String>());
            let version = extract_semver(&combined);
            ProbeOutcome {
                name: name.clone(),
                matched: true,
                value: version.clone().or(first_line),
                version,
                reason: None,
                duration_ms: 0,
            }
        }
        Ok(Err(e)) => ProbeOutcome {
            name: name.clone(),
            matched: false,
            value: None,
            version: None,
            reason: Some(format!("spawn failed: {e}")),
            duration_ms: 0,
        },
        Err(_) => ProbeOutcome {
            name: name.clone(),
            matched: false,
            value: None,
            version: None,
            reason: Some(format!("timed out after {timeout_ms}ms")),
            duration_ms: 0,
        },
    }
}

fn detect_toolchains() -> Vec<String> {
    const CANDIDATES: &[&str] = &[
        "sh",
        "bash",
        "zsh",
        "pwsh",
        "powershell",
        "cmd",
        "cargo",
        "rustc",
        "bun",
        "vp",
        "node",
        "npm",
        "pnpm",
        "xcodebuild",
        "swift",
        "docker",
        "podman",
        "ollama",
        "bazel",
        "bazelisk",
        "buck2",
        "nvcc",
        "nix",
        "python3",
        "uv",
        "go",
        "zig",
        "cmake",
        "cl",
    ];
    let dirs = augmented_probe_path_dirs();

    let mut found = Vec::new();
    for &bin in CANDIDATES {
        if find_bin_in_dirs(bin, &dirs).is_some() {
            found.push(bin.to_string());
        }
    }
    found
}

fn parse_first_u64(s: &str) -> Option<u64> {
    s.split(|c: char| !c.is_ascii_digit())
        .find(|tok| !tok.is_empty())
        .and_then(|tok| tok.parse::<u64>().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_macos_vm_stat_output() {
        let sample = "\
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               100000.
Pages active:                             200000.
Pages inactive:                            50000.
Pages speculative:                         10000.
Pages purgeable:                           40000.
";
        // 200,000 pages * 16384 B = 3276.8 MB -> 3125 MiB
        assert_eq!(parse_macos_vm_stat_free_mb(sample), 3125);
    }

    #[test]
    fn builds_mesh_ws_urls_cleanly() {
        let host = HostConfig {
            url: "https://cloudbuild.example.com".to_string(),
            token: None,
            cf_access_client_id: None,
            cf_access_client_secret: None,
            target: None,
            image: None,
            instance: None,
        };
        assert_eq!(
            build_mesh_ws_url(&host, "/mesh/agent").unwrap(),
            "wss://cloudbuild.example.com/mesh/agent"
        );
        assert_eq!(
            build_mesh_ws_url(&host, "/mesh/session/abc").unwrap(),
            "wss://cloudbuild.example.com/mesh/session/abc"
        );
    }

    #[tokio::test]
    async fn runs_dynamic_capability_probes_and_enforces_shell_prereqs() {
        let mut tags = BTreeSet::new();
        tags.insert(CapabilityTag::parse("shell:sh").unwrap());

        let probes = vec![
            CapabilityProbe::parse_cli_spec("nonexistent_tool_xyz_999").unwrap(),
            CapabilityProbe {
                name: CapabilityTag::parse("missing_shell_probe").unwrap(),
                kind: CapabilityProbeKind::Shell {
                    shell: "nosuchshell999".to_owned(),
                    script: "echo hi".to_owned(),
                },
                min_version: None,
                timeout_ms: Some(1000),
                ttl_secs: None,
            },
            CapabilityProbe {
                name: CapabilityTag::parse("root_exists").unwrap(),
                kind: CapabilityProbeKind::File {
                    path: if cfg!(windows) {
                        "C:\\".to_owned()
                    } else {
                        "/".to_owned()
                    },
                },
                min_version: None,
                timeout_ms: Some(1000),
                ttl_secs: None,
            },
        ];

        let results = run_capability_probes(&probes, &tags).await;
        assert_eq!(results.len(), 3);
        assert!(!results[0].matched);
        assert!(!results[1].matched);
        assert!(
            results[1]
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("missing prerequisite")
        );
        assert!(results[2].matched);
    }
}
