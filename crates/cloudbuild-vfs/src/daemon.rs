use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Mutex;

use crate::blob_store::{BlobStore, CacheStatsSnapshot, HttpAuth};
use crate::config::Config;
use crate::manifest::Manifest;
use crate::mount::{MountedTree, NfsLocking};
use crate::push::Remote;
use crate::vfs::FsStatsSnapshot;

pub fn socket_path() -> Result<PathBuf> {
    if let Ok(p) =
        std::env::var("CLOUDBUILD_VFS_SOCKET").or_else(|_| std::env::var("CLOUDCACHE_SOCKET"))
    {
        return Ok(PathBuf::from(p));
    }
    let home = std::env::var("HOME").context("HOME not set")?;
    Ok(PathBuf::from(home).join(".cloudbuild").join("vfs.sock"))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum DaemonReq {
    Ping,
    Mount {
        manifest_path: Option<PathBuf>,
        manifest_name: Option<String>,
        mountpoint: PathBuf,
    },
    Unmount {
        mountpoint: PathBuf,
    },
    Status,
    Stop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MountStatus {
    pub mountpoint: PathBuf,
    pub label: String,
    pub reads: u64,
    pub unique_files_read: usize,
    pub total_files_in_tree: u64,
    pub logical_tree_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub pid: u32,
    pub remote: Option<String>,
    pub cache_dir: PathBuf,
    pub local_bytes: u64,
    pub max_bytes: u64,
    pub local_blobs: usize,
    pub stats: DaemonCacheStats,
    pub mounts: Vec<MountStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonCacheStats {
    pub local_hits: u64,
    pub lan_hits: u64,
    pub lan_bytes: u64,
    pub remote_fetches: u64,
    pub remote_bytes: u64,
    pub evictions: u64,
    pub evicted_bytes: u64,
}

impl From<CacheStatsSnapshot> for DaemonCacheStats {
    fn from(s: CacheStatsSnapshot) -> Self {
        Self {
            local_hits: s.local_hits,
            lan_hits: s.lan_hits,
            lan_bytes: s.lan_bytes,
            remote_fetches: s.remote_fetches,
            remote_bytes: s.remote_bytes,
            evictions: s.evictions,
            evicted_bytes: s.evicted_bytes,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DaemonResp {
    Pong { pid: u32 },
    Ok { message: String },
    Status { data: DaemonStatus },
    Err { error: String },
}

impl DaemonResp {
    /// The message of a request that answers with one (mount, unmount, stop).
    pub fn into_message(self) -> Result<String> {
        match self {
            Self::Ok { message } => Ok(message),
            Self::Err { error } => bail!("{error}"),
            unexpected @ (Self::Pong { .. } | Self::Status { .. }) => {
                bail!("unexpected daemon response: {unexpected:?}")
            }
        }
    }

    /// The answer to a status request.
    pub fn into_status(self) -> Result<DaemonStatus> {
        match self {
            Self::Status { data } => Ok(data),
            Self::Err { error } => bail!("{error}"),
            unexpected @ (Self::Pong { .. } | Self::Ok { .. }) => {
                bail!("unexpected daemon response: {unexpected:?}")
            }
        }
    }
}

struct ActiveMount {
    label: String,
    /// The remote tree name when mounted with `manifest_name`; its lease is refreshed.
    remote_name: Option<String>,
    tree: MountedTree,
}

/// How often the daemon looks up each mounted remote tree so retention keeps it (RFD0003).
/// Far inside the default 30-day retention window; `CLOUDCACHE_LEASE_SECS` overrides it.
fn lease_interval() -> Duration {
    std::env::var("CLOUDCACHE_LEASE_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&s| s > 0)
        .map_or(Duration::from_secs(6 * 60 * 60), Duration::from_secs)
}

/// Refreshes every mounted remote tree once; warns when one no longer exists remotely.
async fn refresh_leases(state: &Arc<Mutex<DaemonState>>) {
    let (remote, auth, names) = {
        let guard = state.lock().await;
        let names: Vec<String> = guard
            .mounts
            .values()
            .filter_map(|m| m.remote_name.clone())
            .collect();
        (guard.remote.clone(), guard.auth.clone(), names)
    };
    let Some(remote) = remote else { return };
    for name in names {
        match Remote::new(&remote, &auth).manifest_exists(&name).await {
            Ok(true) => eprintln!("cloudcache daemon: refreshed lease on {name}"),
            Ok(false) => eprintln!(
                "cloudcache daemon: tree {name} no longer exists remotely; reads of files not yet cached may fail"
            ),
            Err(e) => eprintln!("cloudcache daemon: could not refresh lease on {name}: {e:#}"),
        }
    }
}

struct DaemonState {
    remote: Option<String>,
    auth: HttpAuth,
    cache_dir: PathBuf,
    max_bytes: u64,
    blobs: Arc<BlobStore>,
    mounts: BTreeMap<PathBuf, ActiveMount>,
    next_mount_id: u64,
}

impl DaemonState {
    fn unmount_all(&mut self) {
        let keys: Vec<PathBuf> = self.mounts.keys().cloned().collect();
        for k in keys {
            if let Some(active) = self.mounts.remove(&k) {
                let _ = active.tree.unmount();
            }
        }
    }
}

pub async fn run_daemon() -> Result<()> {
    let state = load_state()?;
    run_daemon_with_state(state).await
}

pub async fn run_daemon_configured(
    remote: Option<String>,
    auth: HttpAuth,
    lan_peers: Vec<String>,
    cache_dir: PathBuf,
    max_bytes: u64,
) -> Result<()> {
    let blobs = Arc::new(BlobStore::new(
        cache_dir.join("blobs"),
        max_bytes,
        remote.clone(),
        &auth,
    )?);
    blobs.set_lan_peers(lan_peers);
    let state = DaemonState {
        remote,
        auth,
        cache_dir,
        max_bytes,
        blobs,
        mounts: BTreeMap::new(),
        next_mount_id: 1,
    };
    run_daemon_with_state(state).await
}

async fn run_daemon_with_state(state: DaemonState) -> Result<()> {
    let sock = socket_path()?;
    claim_socket(&sock).await?;
    let state = Arc::new(Mutex::new(state));
    let listener = UnixListener::bind(&sock)
        .with_context(|| format!("bind VFS daemon socket {}", sock.display()))?;
    eprintln!(
        "cloudbuild vfs daemon listening on {} (pid {})",
        sock.display(),
        std::process::id()
    );

    let leases = spawn_lease_refresher(state.clone());
    accept_until_shutdown(&listener, &state).await;
    leases.abort();
    state.lock().await.unmount_all();
    let _ = std::fs::remove_file(&sock);
    Ok(())
}

/// Makes the socket path ours: fails if a live daemon answers on it, clears a stale one.
async fn claim_socket(sock: &Path) -> Result<()> {
    if let Some(p) = sock.parent() {
        std::fs::create_dir_all(p)?;
    }
    if sock.exists() {
        if send_request(sock, &DaemonReq::Ping).await.is_ok() {
            bail!("cloudcache daemon already running at {}", sock.display());
        }
        let _ = std::fs::remove_file(sock);
    }
    Ok(())
}

fn load_state() -> Result<DaemonState> {
    let cfg = Config::load()?;
    let cache_dir = cfg
        .cache_dir
        .clone()
        .unwrap_or(Config::default_cache_dir()?);
    let max_bytes = cfg.max_cache_mb.unwrap_or(20_480) * 1024 * 1024;
    let auth = HttpAuth {
        bearer_token: cfg.resolved_token(),
        access_jwt: cfg.resolved_access_jwt(),
        ..HttpAuth::default()
    };
    let blobs = Arc::new(BlobStore::new(
        cache_dir.join("blobs"),
        max_bytes,
        cfg.remote.clone(),
        &auth,
    )?);
    Ok(DaemonState {
        remote: cfg.remote,
        auth,
        cache_dir,
        max_bytes,
        blobs,
        mounts: BTreeMap::new(),
        next_mount_id: 1,
    })
}

/// Looks every mounted remote tree up each lease interval, so retention keeps it (RFD0003).
fn spawn_lease_refresher(state: Arc<Mutex<DaemonState>>) -> tokio::task::JoinHandle<()> {
    let period = lease_interval();
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        loop {
            ticks.tick().await;
            refresh_leases(&state).await;
        }
    })
}

/// Serves clients until Ctrl-C or a `stop` request.
async fn accept_until_shutdown(listener: &UnixListener, state: &Arc<Mutex<DaemonState>>) {
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let stream = match accepted {
                    Ok((stream, _)) => stream,
                    Err(e) => {
                        eprintln!("daemon accept error: {e}");
                        continue;
                    }
                };
                let state = state.clone();
                let shutdown_tx = shutdown_tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_client(stream, state, shutdown_tx).await {
                        eprintln!("daemon client error: {e:#}");
                    }
                });
            }
        }
    }
}

async fn handle_client(
    stream: UnixStream,
    state: Arc<Mutex<DaemonState>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        return Ok(());
    }
    let resp = match serde_json::from_str::<DaemonReq>(&line) {
        Ok(req) => respond(req, &state, &shutdown_tx).await,
        Err(e) => DaemonResp::Err {
            error: format!("invalid request: {e}"),
        },
    };
    write_resp(&mut write_half, &resp).await
}

/// The daemon's answer to one request.
async fn respond(
    req: DaemonReq,
    state: &Arc<Mutex<DaemonState>>,
    shutdown_tx: &tokio::sync::watch::Sender<bool>,
) -> DaemonResp {
    let answered = match req {
        DaemonReq::Ping => {
            return DaemonResp::Pong {
                pid: std::process::id(),
            };
        }
        DaemonReq::Mount {
            manifest_path,
            manifest_name,
            mountpoint,
        } => handle_mount(state, manifest_path, manifest_name, mountpoint).await,
        DaemonReq::Unmount { mountpoint } => handle_unmount(state, &mountpoint).await,
        DaemonReq::Status => {
            return DaemonResp::Status {
                data: status(&*state.lock().await),
            };
        }
        DaemonReq::Stop => {
            state.lock().await.unmount_all();
            let _ = shutdown_tx.send(true);
            Ok("daemon stopping".to_owned())
        }
    };
    match answered {
        Ok(message) => DaemonResp::Ok { message },
        Err(e) => DaemonResp::Err {
            error: format!("{e:#}"),
        },
    }
}

async fn handle_unmount(state: &Arc<Mutex<DaemonState>>, mountpoint: &Path) -> Result<String> {
    let canonical = normalize_path(mountpoint);
    let active = state
        .lock()
        .await
        .mounts
        .remove(&canonical)
        .with_context(|| format!("not mounted by daemon: {}", canonical.display()))?;
    active.tree.unmount().context("unmount failed")?;
    Ok(format!("unmounted {}", canonical.display()))
}

fn status(state: &DaemonState) -> DaemonStatus {
    let mounts = state
        .mounts
        .iter()
        .map(|(mp, active)| {
            let s: FsStatsSnapshot = active.tree.stats();
            MountStatus {
                mountpoint: mp.clone(),
                label: active.label.clone(),
                reads: s.reads,
                unique_files_read: s.unique_files_read,
                total_files_in_tree: s.total_files_in_tree,
                logical_tree_bytes: s.logical_tree_bytes,
            }
        })
        .collect();
    DaemonStatus {
        pid: std::process::id(),
        remote: state.remote.clone(),
        cache_dir: state.cache_dir.clone(),
        local_bytes: state.blobs.local_bytes(),
        max_bytes: state.max_bytes,
        local_blobs: state.blobs.local_blob_count(),
        stats: state.blobs.stats.snapshot().into(),
        mounts,
    }
}

async fn handle_mount(
    state: &Arc<Mutex<DaemonState>>,
    manifest_path: Option<PathBuf>,
    manifest_name: Option<String>,
    mountpoint: PathBuf,
) -> Result<String> {
    let mp = normalize_path(&mountpoint);
    let label = manifest_name
        .clone()
        .or_else(|| manifest_path.as_ref().map(|p| p.display().to_string()))
        .unwrap_or_else(|| "empty".to_owned());

    // Fetch remote manifest if requested (outside the state lock so other RPCs stay responsive).
    let (remote, auth, cache_dir, blobs) = {
        let guard = state.lock().await;
        if let Some(existing) = guard.mounts.get(&mp)
            && existing.label == label
        {
            return Ok(format!("already mounted {} ({label})", mp.display()));
        }
        (
            guard.remote.clone(),
            guard.auth.clone(),
            guard.cache_dir.clone(),
            guard.blobs.clone(),
        )
    };

    let manifest = if let Some(name) = &manifest_name {
        let remote_url = remote
            .as_deref()
            .context("cannot fetch remote manifest without `remote` configured")?;
        Remote::new(remote_url, &auth).fetch_manifest(name).await?
    } else if let Some(p) = &manifest_path {
        Manifest::read_from_file(p)?
    } else {
        Manifest::empty_root()
    };

    let mut guard = state.lock().await;
    if let Some(prev) = guard.mounts.remove(&mp) {
        let _ = prev.tree.unmount();
    }
    let mount_id = guard.next_mount_id;
    guard.next_mount_id += 1;
    let dirty_dir = cache_dir
        .join("dirty")
        .join(format!("daemon-{}-{mount_id}", std::process::id()));

    let tree =
        MountedTree::mount(manifest, blobs, mp.clone(), dirty_dir, NfsLocking::Local).await?;
    guard.mounts.insert(
        mp.clone(),
        ActiveMount {
            label: label.clone(),
            remote_name: manifest_name.clone(),
            tree,
        },
    );
    Ok(format!("mounted {label} at {}", mp.display()))
}

fn normalize_path(p: &Path) -> PathBuf {
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(p)
    }
}

async fn write_resp(w: &mut tokio::net::unix::OwnedWriteHalf, resp: &DaemonResp) -> Result<()> {
    let mut json = serde_json::to_string(resp)?;
    json.push('\n');
    w.write_all(json.as_bytes()).await?;
    w.flush().await?;
    Ok(())
}

pub async fn send_request(sock: &Path, req: &DaemonReq) -> Result<DaemonResp> {
    let mut stream = UnixStream::connect(sock)
        .await
        .with_context(|| format!("connect to daemon at {}", sock.display()))?;
    let mut json = serde_json::to_string(req)?;
    json.push('\n');
    stream.write_all(json.as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let resp: DaemonResp = serde_json::from_str(&line).context("decode daemon response")?;
    Ok(resp)
}

pub fn doctor(fix: bool) -> Result<()> {
    let cfg_path = Config::default_path()?;
    let cfg = Config::load()?;
    println!("config: {}", cfg_path.display());
    println!("  remote: {}", cfg.remote.as_deref().unwrap_or("<unset>"));
    println!(
        "  auth:   {}",
        if cfg.resolved_token().is_some() {
            "bearer token"
        } else if cfg.access_app.is_some() {
            "cloudflare access"
        } else {
            "<unset>"
        }
    );

    let sock = socket_path()?;
    let sock_exists = sock.exists();
    let sock_live = sock_exists && std::os::unix::net::UnixStream::connect(&sock).is_ok();
    println!(
        "daemon socket: {} ({})",
        sock.display(),
        if sock_live {
            "running"
        } else if sock_exists {
            "STALE"
        } else {
            "not running"
        }
    );
    if sock_exists && !sock_live && fix {
        let _ = std::fs::remove_file(&sock);
        println!("  fixed: removed stale socket {}", sock.display());
    }

    // Inspect OS mounts for loopback NFSv3 (127.0.0.1:/) or FUSE (cloudcache).
    let out = Command::new("mount").output().context("run `mount`")?;
    let text = String::from_utf8_lossy(&out.stdout);
    let mut found_mounts = Vec::new();
    for line in text.lines() {
        if (line.starts_with("127.0.0.1:/ on ") || line.starts_with("cloudcache on "))
            && let Some(rest) = line.split(" on ").nth(1)
            && let Some(mp) = rest.split(" (").next()
        {
            found_mounts.push(PathBuf::from(mp));
        }
    }

    if found_mounts.is_empty() {
        println!("os mounts: none");
    } else {
        println!("os mounts ({}):", found_mounts.len());
        for mp in &found_mounts {
            let stale = !sock_live;
            println!(
                "  {} ({})",
                mp.display(),
                if stale { "ORPHANED" } else { "active" }
            );
            if stale && fix {
                let _ = crate::mount::unmount_path(mp);
                println!("    fixed: unmounted {}", mp.display());
            }
        }
        if !sock_live && !fix {
            println!(
                "hint: run `cloudcache doctor --fix` to clean orphaned mounts and stale sockets."
            );
        }
    }
    Ok(())
}

/// Ensure the background daemon is running; spawns it detached if needed and waits for `Ping`.
pub async fn ensure_daemon_running() -> Result<PathBuf> {
    let sock = socket_path()?;
    if send_request(&sock, &DaemonReq::Ping).await.is_ok() {
        return Ok(sock);
    }

    let exe = std::env::current_exe().context("resolve cloudcache executable")?;
    let log_path = sock
        .parent()
        .unwrap_or_else(|| Path::new("/tmp"))
        .join("daemon.log");
    if let Some(p) = log_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let log_err = log_file.try_clone()?;

    Command::new(exe)
        .args(["mount", "--daemon"])
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .spawn()
        .context("spawn background cloudbuild VFS daemon")?;

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut backoff = Duration::from_millis(15);
    while Instant::now() < deadline {
        if send_request(&sock, &DaemonReq::Ping).await.is_ok() {
            return Ok(sock);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(100));
    }
    bail!(
        "timed out waiting for cloudcache daemon at {} (see {})",
        sock.display(),
        log_path.display()
    )
}
