//! `cloudbuild rbe` — REAPI v2.2 gRPC gateway backed by CloudBuild Mesh + Cloudflare R2 CAS.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use cloudbuild_protocol::{
    ColorMode, ContentHash, ExecRunParams, Manifest, ManifestEntry, ManifestEntryKind,
    OutputStream, RelPath, RouteConstraints, WorkspaceApplyParams, WorkspaceDiffParams,
    WorkspaceId,
};
use cloudbuild_rbe::{
    ActionExecRequest, ActionExecResult, ActionExecutor, CollectedOutputDir, CollectedOutputFile,
    RbeGateway, serve_rbe,
};
use tracing::{debug, info};

use crate::client::RpcClient;
use crate::config::{Config, HostConfig};
use crate::relay::build_tiered_cas;

pub struct RbeServeOptions {
    pub listen: SocketAddr,
    pub host: HostConfig,
    pub default_constraints: RouteConstraints,
}

/// Runs the REAPI v2.2 gRPC gateway (`Capabilities`, `CAS`, `ByteStream`, `ActionCache`, `Execution`)
/// backed by the configured tiered cache waterfall (L1 local disk -> L2 peer storage -> L3 R2).
pub async fn run_rbe_gateway(opts: RbeServeOptions) -> Result<()> {
    let base_url = opts.host.http_base_url()?;
    let cfg = Config::load().unwrap_or_default();
    let self_node = cfg
        .agent
        .as_ref()
        .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));
    let (cas, tiers) = build_tiered_cas(&cfg, &opts.host, self_node.as_deref()).await?;
    let tier_summary = tiers
        .iter()
        .filter(|t| t.reachable)
        .map(|t| t.name.as_str())
        .collect::<Vec<_>>()
        .join(" -> ");
    let executor = Arc::new(MeshActionExecutor::new(opts.host));
    let gateway = Arc::new(RbeGateway::new(cas, executor, opts.default_constraints));

    info!(
        listen = %opts.listen,
        upstream = %base_url,
        cache_tiers = %tier_summary,
        "starting CloudBuild REAPI v2.2 RBE gateway"
    );
    eprintln!(
        "cloudbuild rbe: listening on grpc://{} -> {} (cache: {})",
        opts.listen, base_url, tier_summary
    );
    eprintln!(
        "  bazel build --remote_executor=grpc://{} //...",
        opts.listen
    );

    serve_rbe(opts.listen, gateway).await
}

const MAX_SHA256_TO_BLAKE3_CACHE: usize = 65_536;

/// Pool of reusable warm RBE workspace slot IDs (`rbe-slot-0`, `rbe-slot-1`, ...).
///
/// Reusing a compact set of workspace slots keeps immutable toolchains (`rustc`, `libstd`,
/// `wrapped_clang`, node/bun runtimes) warm on remote peer disks instead of cold-materializing
/// and leaking hundreds of one-shot `rbe-<hash>-<pid>-<n>` directories.
struct WorkspaceSlotPool {
    in_use: Mutex<BTreeSet<usize>>,
}

struct WorkspaceSlotGuard {
    pool: Arc<WorkspaceSlotPool>,
    slot: usize,
    ws_id: WorkspaceId,
}

impl Drop for WorkspaceSlotGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.pool.in_use.lock() {
            guard.remove(&self.slot);
        }
    }
}

impl WorkspaceSlotPool {
    fn new() -> Self {
        Self {
            in_use: Mutex::new(BTreeSet::new()),
        }
    }

    fn acquire(self: &Arc<Self>) -> Result<WorkspaceSlotGuard> {
        let slot = {
            let mut guard = self.in_use.lock().unwrap_or_else(|e| e.into_inner());
            let mut s = 0usize;
            while guard.contains(&s) {
                s += 1;
            }
            guard.insert(s);
            s
        };
        let ws_id = WorkspaceId::parse(format!("rbe-slot-{slot}"))
            .map_err(|e| anyhow::anyhow!("invalid workspace id: {e}"))?;
        Ok(WorkspaceSlotGuard {
            pool: Arc::clone(self),
            slot,
            ws_id,
        })
    }
}

/// Executes REAPI v2.2 actions on CloudBuild mesh nodes or Cloudflare Containers over WebSocket.
pub struct MeshActionExecutor {
    host: HostConfig,
    slots: Arc<WorkspaceSlotPool>,
    sha256_to_blake3: Arc<RwLock<HashMap<String, ContentHash>>>,
}

impl MeshActionExecutor {
    pub fn new(host: HostConfig) -> Self {
        Self {
            host,
            slots: Arc::new(WorkspaceSlotPool::new()),
            sha256_to_blake3: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn resolve_blake3(&self, sha256: &str, bytes: &[u8]) -> ContentHash {
        if !sha256.is_empty()
            && let Ok(guard) = self.sha256_to_blake3.read()
            && let Some(hit) = guard.get(sha256)
        {
            return *hit;
        }
        let hash = ContentHash::from_bytes(*blake3::hash(bytes).as_bytes());
        if !sha256.is_empty()
            && let Ok(mut guard) = self.sha256_to_blake3.write()
        {
            if guard.len() >= MAX_SHA256_TO_BLAKE3_CACHE {
                guard.clear();
            }
            guard.insert(sha256.to_owned(), hash);
        }
        hash
    }
}

fn posix_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn normalize_rel(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_start_matches("./").trim_end_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn join_workdir(workdir: &str, rel: &str) -> String {
    let wd = workdir.trim().trim_matches('/');
    let r = rel.trim().trim_start_matches("./").trim_end_matches('/');
    if wd.is_empty() {
        r.to_owned()
    } else if r.is_empty() {
        wd.to_owned()
    } else {
        format!("{wd}/{r}")
    }
}

#[async_trait]
impl ActionExecutor for MeshActionExecutor {
    async fn execute(&self, req: ActionExecRequest) -> Result<ActionExecResult> {
        if req.command_args.is_empty() {
            bail!("REAPI command arguments cannot be empty");
        }

        let slot_guard = self.slots.acquire()?;
        let ws_id = slot_guard.ws_id.clone();
        let input_fetch_start = SystemTime::now();

        // Retry transiently when a burst (e.g. `bazel --jobs=32`) momentarily saturates peer slots.
        const CONNECT_BACKOFF_MS: [u64; 9] =
            [250, 500, 1_000, 1_500, 2_000, 2_500, 3_000, 3_000, 3_000];
        let mut rpc_opt = None;
        let mut last_err = None;
        for (attempt, delay_ms) in CONNECT_BACKOFF_MS
            .iter()
            .copied()
            .map(Some)
            .chain(std::iter::once(None))
            .enumerate()
        {
            match RpcClient::connect_with_constraints(&self.host, Some(&ws_id), &req.constraints)
                .await
            {
                Ok(rpc) => {
                    rpc_opt = Some(rpc);
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                    if let Some(ms) = delay_ms {
                        debug!(
                            action = %req.action_hash,
                            attempt = attempt + 1,
                            "mesh connect transiently failed (peer slots busy); backing off"
                        );
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                }
            }
        }
        let mut rpc = rpc_opt.ok_or_else(|| {
            last_err
                .unwrap_or_else(|| anyhow::anyhow!("failed to connect to CloudBuild mesh"))
                .context("failed to connect to CloudBuild mesh for RBE action")
        })?;

        let routed_to = rpc
            .routed_to()
            .map(str::to_owned)
            .unwrap_or_else(|| self.host.url.clone());

        let result =
            execute_on_rpc(self, &mut rpc, &ws_id, &routed_to, req, input_fetch_start).await;
        // Always close cleanly so MeshHub immediately releases the agent job slot back to 0/N.
        rpc.close().await;
        drop(slot_guard);
        result
    }
}

async fn execute_on_rpc(
    executor: &MeshActionExecutor,
    rpc: &mut RpcClient,
    ws_id: &WorkspaceId,
    routed_to: &str,
    req: ActionExecRequest,
    input_fetch_start: SystemTime,
) -> Result<ActionExecResult> {
    let host_info = rpc.host_info().await?;
    let is_windows = host_info.os.eq_ignore_ascii_case("windows");

    // 1. Sync REAPI input_root files and symlinks to remote workspace via BLAKE3 CAS
    //    (memoized by REAPI SHA-256 digest so immutable toolchains aren't re-hashed every action).
    let mut entries =
        Vec::with_capacity(req.input_tree.files.len() + req.input_tree.symlinks.len());
    let mut blobs_by_hash: BTreeMap<ContentHash, Bytes> = BTreeMap::new();
    for f in &req.input_tree.files {
        let rel = RelPath::parse(&f.rel_path)
            .with_context(|| format!("invalid input rel_path {:?}", f.rel_path))?;
        let hash = executor.resolve_blake3(&f.sha256, &f.bytes);
        blobs_by_hash.entry(hash).or_insert_with(|| f.bytes.clone());
        entries.push(ManifestEntry {
            path: rel,
            kind: ManifestEntryKind::File {
                hash,
                len: f.bytes.len() as u64,
                mode: if f.executable { 0o755 } else { 0o644 },
            },
        });
    }
    for sym in &req.input_tree.symlinks {
        let rel = RelPath::parse(&sym.rel_path)
            .with_context(|| format!("invalid input symlink {:?}", sym.rel_path))?;
        entries.push(ManifestEntry {
            path: rel,
            kind: ManifestEntryKind::Symlink {
                target: sym.target.clone(),
            },
        });
    }

    let manifest = Manifest { entries };

    let diff = rpc
        .workspace_diff(&WorkspaceDiffParams {
            workspace_id: ws_id.clone(),
            manifest: manifest.clone(),
        })
        .await?;

    if !diff.missing_blobs.is_empty() {
        let missing_items: Vec<(ContentHash, Bytes)> = diff
            .missing_blobs
            .iter()
            .filter_map(|h| blobs_by_hash.get(h).map(|b| (*h, b.clone())))
            .collect();
        rpc.upload_blobs_bytes_bulk(&missing_items).await?;
    }

    rpc.workspace_apply(&WorkspaceApplyParams {
        workspace_id: ws_id.clone(),
        manifest,
        preserve_dirs: Vec::new(),
    })
    .await?;

    let input_fetch_completed = SystemTime::now();

    // 2. Collect directories that must exist before executing (REAPI requires output parent dirs
    //    and empty input directories to exist prior to command spawn).
    let mut mkdirs: BTreeSet<String> = BTreeSet::new();
    for d in &req.input_tree.directories {
        if let Some(clean) = normalize_rel(d) {
            mkdirs.insert(clean);
        }
    }
    if let Some(wd) = normalize_rel(&req.working_dir) {
        mkdirs.insert(wd);
    }
    for out_f in req.output_files.iter().chain(req.output_paths.iter()) {
        let full = join_workdir(&req.working_dir, out_f);
        if let Some((parent, _)) = full.rsplit_once('/')
            && !parent.is_empty()
        {
            mkdirs.insert(parent.to_owned());
        }
    }
    for out_d in &req.output_directories {
        let full = join_workdir(&req.working_dir, out_d);
        if !full.is_empty() {
            mkdirs.insert(full);
        }
    }
    for sym in &req.input_tree.symlinks {
        if let Some((parent, _)) = sym.rel_path.rsplit_once('/')
            && !parent.is_empty()
        {
            mkdirs.insert(parent.to_owned());
        }
    }

    // Collect declared output paths to clean before execution so reused workspaces never leak
    // stale artifacts from prior actions (and pre-create parent dirs per REAPI spec).
    let mut clean_outputs: BTreeSet<String> = BTreeSet::new();
    for out_p in req
        .output_files
        .iter()
        .chain(req.output_directories.iter())
        .chain(req.output_paths.iter())
    {
        let full = join_workdir(&req.working_dir, out_p);
        if !full.is_empty() {
            clean_outputs.insert(full);
        }
    }

    // Build artifact_dirs for recursive output directory discovery on the remote host.
    let mut artifact_dir_set: BTreeSet<String> = BTreeSet::new();
    for d in req.output_directories.iter().chain(req.output_paths.iter()) {
        let full = join_workdir(&req.working_dir, d);
        if !full.is_empty() {
            artifact_dir_set.insert(full);
        }
    }
    let artifact_dirs: Vec<RelPath> = artifact_dir_set
        .iter()
        .filter_map(|p| RelPath::parse(p).ok())
        .collect();

    let cwd_rel = normalize_rel(&req.working_dir)
        .map(RelPath::parse)
        .transpose()
        .context("invalid working_directory")?;

    // 3. Execute command (on POSIX, fold cleanup + mkdir + symlink setup into one zero-overhead sh -c exec).
    let exec_start = SystemTime::now();
    let mut stdout_buf = String::new();
    let mut stderr_buf = String::new();

    let (program, args) = if !is_windows {
        let needs_shell = !clean_outputs.is_empty()
            || !mkdirs.is_empty()
            || !req.input_tree.symlinks.is_empty()
            || (req.command_args[0].contains('/') && !req.command_args[0].starts_with('/'));
        if needs_shell {
            let mut setup_parts = Vec::new();
            if !clean_outputs.is_empty() {
                let quoted_clean: Vec<String> =
                    clean_outputs.iter().map(|p| posix_quote(p)).collect();
                // chmod u+rwx first so read-only npm extracted directories can be cleaned cleanly.
                setup_parts.push(format!(
                    "(chmod -R u+rwx {} 2>/dev/null || true) && rm -rf {}",
                    quoted_clean.join(" "),
                    quoted_clean.join(" ")
                ));
            }
            if !mkdirs.is_empty() {
                let quoted_dirs: Vec<String> = mkdirs.iter().map(|d| posix_quote(d)).collect();
                setup_parts.push(format!("mkdir -p {}", quoted_dirs.join(" ")));
            }
            for sym in &req.input_tree.symlinks {
                setup_parts.push(format!(
                    "ln -sfn {} {}",
                    posix_quote(&sym.target),
                    posix_quote(&sym.rel_path)
                ));
            }
            // If working_dir is set, setup paths are relative to workspace root, then cd before exec.
            let script = if let Some(wd) = normalize_rel(&req.working_dir) {
                setup_parts.push(format!("cd {}", posix_quote(&wd)));
                setup_parts.push("exec \"$@\"".to_owned());
                setup_parts.join(" && ")
            } else {
                setup_parts.push("exec \"$@\"".to_owned());
                setup_parts.join(" && ")
            };
            let mut sh_args = vec!["-c".to_owned(), script, "cloudbuild-rbe".to_owned()];
            sh_args.extend(req.command_args.clone());
            ("/bin/sh".to_owned(), sh_args)
        } else {
            (req.command_args[0].clone(), req.command_args[1..].to_vec())
        }
    } else {
        // Windows: create missing parent directories first if needed.
        if !mkdirs.is_empty() {
            let win_cmds: Vec<String> = mkdirs
                .iter()
                .map(|d| {
                    let win_d = d.replace('/', "\\");
                    format!("if not exist \"{win_d}\" mkdir \"{win_d}\"")
                })
                .collect();
            let _ = rpc
                .exec_run_no_signal(
                    &ExecRunParams {
                        workspace_id: ws_id.clone(),
                        program: "cmd".to_owned(),
                        args: vec!["/C".to_owned(), win_cmds.join(" && ")],
                        env: BTreeMap::new(),
                        cwd_rel: None,
                        color: ColorMode::Never,
                        fetch_artifacts: false,
                        artifact_dirs: Vec::new(),
                    },
                    |_, _| {},
                )
                .await?;
        }
        (req.command_args[0].clone(), req.command_args[1..].to_vec())
    };

    // Note: when POSIX shell wrapper handles `cd working_dir`, spawn from workspace root so
    // `mkdir -p` / `ln -sfn` operate on workspace-root-relative paths.
    let spawn_cwd = if !is_windows && program == "/bin/sh" {
        None
    } else {
        cwd_rel
    };

    let exec_res = rpc
        .exec_run_no_signal(
            &ExecRunParams {
                workspace_id: ws_id.clone(),
                program,
                args,
                env: req.env,
                cwd_rel: spawn_cwd,
                color: ColorMode::Never,
                fetch_artifacts: !artifact_dirs.is_empty(),
                artifact_dirs,
            },
            |stream, text| match stream {
                OutputStream::Stdout => stdout_buf.push_str(text),
                OutputStream::Stderr => stderr_buf.push_str(text),
            },
        )
        .await?;

    let exec_completed = SystemTime::now();

    // 4. Collect declared output files & output directories from the remote node.
    let mut output_files = Vec::new();
    let mut output_directories = Vec::new();

    // Index discovered directory artifacts by path for fast directory collection.
    // On direct LAN peers, pre-fetch all discovered regular files in a single LZ4 HTTP round-trip!
    let discovered = exec_res.artifacts;
    let bulk_paths: Vec<RelPath> = discovered
        .iter()
        .filter(|a| !a.is_dir && a.symlink_target.is_none())
        .map(|a| a.path.clone())
        .collect();
    let mut bulk_downloaded = if bulk_paths.len() > 1 {
        rpc.try_download_artifacts_bytes_bulk(ws_id, &bulk_paths)
            .await
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };

    // 4a. Explicit output_directories
    for out_dir in &req.output_directories {
        let ws_prefix = join_workdir(&req.working_dir, out_dir);
        let match_prefix = format!("{ws_prefix}/");
        let mut dir_files = Vec::new();
        let mut dir_symlinks = Vec::new();
        let mut has_dir_marker = false;
        for art in &discovered {
            let p = art.path.as_str();
            if art.is_dir && p == ws_prefix {
                has_dir_marker = true;
                continue;
            }
            if !p.starts_with(&match_prefix) || art.is_dir {
                continue;
            }
            let rel_within_wd = strip_workdir(&req.working_dir, p);
            if let Some(target) = &art.symlink_target {
                dir_symlinks.push(cloudbuild_rbe::InputSymlink {
                    rel_path: rel_within_wd,
                    target: target.clone(),
                });
            } else if let Some(bytes) = bulk_downloaded.remove(p) {
                dir_files.push(CollectedOutputFile {
                    path: rel_within_wd,
                    bytes: Bytes::from(bytes),
                    executable: art.mode & 0o111 != 0,
                });
            } else {
                let (bytes, meta) = rpc.download_artifact_bytes(ws_id, &art.path).await?;
                dir_files.push(CollectedOutputFile {
                    path: rel_within_wd,
                    bytes: Bytes::from(bytes),
                    executable: meta.mode & 0o111 != 0,
                });
            }
        }
        if has_dir_marker
            || !dir_files.is_empty()
            || !dir_symlinks.is_empty()
            || exec_res.exit_code == 0
        {
            output_directories.push(CollectedOutputDir {
                path: out_dir.clone(),
                files: dir_files,
                symlinks: dir_symlinks,
            });
        }
    }

    // 4b. Explicit output_files
    for out_file in &req.output_files {
        let ws_path = join_workdir(&req.working_dir, out_file);
        if let Ok(rel) = RelPath::parse(&ws_path) {
            match rpc.download_artifact_bytes(ws_id, &rel).await {
                Ok((bytes, meta)) => {
                    output_files.push(CollectedOutputFile {
                        path: out_file.clone(),
                        bytes: Bytes::from(bytes),
                        executable: meta.mode & 0o111 != 0,
                    });
                }
                Err(e) => {
                    debug!(path = %out_file, err = %e, "declared output_file not present");
                }
            }
        }
    }

    // 4c. Unified REAPI v2.1+ output_paths (may be a file OR a directory — including empty dirs & symlinks!)
    for out_path in &req.output_paths {
        let ws_path = join_workdir(&req.working_dir, out_path);
        let dir_prefix = format!("{ws_path}/");
        let has_dir_marker = discovered
            .iter()
            .any(|a| a.is_dir && a.path.as_str() == ws_path);
        let matching_children: Vec<_> = discovered
            .iter()
            .filter(|a| !a.is_dir && a.path.as_str().starts_with(&dir_prefix))
            .collect();

        if has_dir_marker || !matching_children.is_empty() {
            let mut dir_files = Vec::new();
            let mut dir_symlinks = Vec::new();
            for art in matching_children {
                let rel_within_wd = strip_workdir(&req.working_dir, art.path.as_str());
                if let Some(target) = &art.symlink_target {
                    dir_symlinks.push(cloudbuild_rbe::InputSymlink {
                        rel_path: rel_within_wd,
                        target: target.clone(),
                    });
                } else if let Some(bytes) = bulk_downloaded.remove(art.path.as_str()) {
                    dir_files.push(CollectedOutputFile {
                        path: rel_within_wd,
                        bytes: Bytes::from(bytes),
                        executable: art.mode & 0o111 != 0,
                    });
                } else {
                    let (bytes, meta) = rpc.download_artifact_bytes(ws_id, &art.path).await?;
                    dir_files.push(CollectedOutputFile {
                        path: rel_within_wd,
                        bytes: Bytes::from(bytes),
                        executable: meta.mode & 0o111 != 0,
                    });
                }
            }
            output_directories.push(CollectedOutputDir {
                path: out_path.clone(),
                files: dir_files,
                symlinks: dir_symlinks,
            });
        } else if let Ok(rel) = RelPath::parse(&ws_path) {
            match rpc.download_artifact_bytes(ws_id, &rel).await {
                Ok((bytes, meta)) => {
                    output_files.push(CollectedOutputFile {
                        path: out_path.clone(),
                        bytes: Bytes::from(bytes),
                        executable: meta.mode & 0o111 != 0,
                    });
                }
                Err(e) => {
                    debug!(path = %out_path, err = %e, "declared output_path not present");
                }
            }
        }
    }

    Ok(ActionExecResult {
        exit_code: exec_res.exit_code,
        stdout: Bytes::from(stdout_buf),
        stderr: Bytes::from(stderr_buf),
        output_files,
        output_directories,
        worker_id: routed_to.to_owned(),
        input_fetch_start,
        input_fetch_completed,
        exec_start,
        exec_completed,
    })
}

fn strip_workdir(workdir: &str, full_path: &str) -> String {
    let wd = workdir.trim().trim_matches('/');
    if wd.is_empty() {
        return full_path.to_owned();
    }
    let prefix = format!("{wd}/");
    full_path
        .strip_prefix(&prefix)
        .unwrap_or(full_path)
        .to_owned()
}

/// Locate the user's `~/.bazelrc` path (`$HOME/.bazelrc` or `%USERPROFILE%\.bazelrc`).
pub fn user_bazelrc_path() -> Option<PathBuf> {
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return Some(PathBuf::from(home).join(".bazelrc"));
    }
    if let Ok(profile) = std::env::var("USERPROFILE")
        && !profile.is_empty()
    {
        return Some(PathBuf::from(profile).join(".bazelrc"));
    }
    None
}

fn bazel_on_path() -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    let candidates: &[&str] = if cfg!(windows) {
        &["bazel.exe", "bazelisk.exe", "bazel.bat"]
    } else {
        &["bazel", "bazelisk"]
    };
    for dir in std::env::split_paths(&path_var) {
        for bin in candidates {
            if dir.join(bin).is_file() {
                return true;
            }
        }
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BazelrcUpdateOutcome {
    AlreadyConfigured,
    Updated,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct BazelrcStatus {
    pub path: Option<String>,
    pub exists: bool,
    pub bazel_installed: bool,
    pub configured: bool,
}

/// Inspect whether `~/.bazelrc` exists and already points at `rbe_listen`.
pub fn inspect_bazelrc_status(rbe_listen: SocketAddr) -> BazelrcStatus {
    let bazel_installed = bazel_on_path();
    let Some(path) = user_bazelrc_path() else {
        return BazelrcStatus {
            path: None,
            exists: false,
            bazel_installed,
            configured: false,
        };
    };
    let exists = path.exists();
    let target_url = format!("grpc://{rbe_listen}");
    let configured = exists
        && fs::read_to_string(&path)
            .map(|contents| {
                contents.lines().any(|line| {
                    let trimmed = line.trim();
                    !trimmed.starts_with('#')
                        && (trimmed.contains(&target_url)
                            || trimmed.starts_with("build:cloud --remote_executor="))
                })
            })
            .unwrap_or(false);
    BazelrcStatus {
        path: Some(path.display().to_string()),
        exists,
        bazel_installed,
        configured,
    }
}

/// Idempotently add `build:cloud --remote_executor=grpc://<listen>` to `bazelrc_path`.
pub fn ensure_bazelrc_configured(
    bazelrc_path: &Path,
    rbe_listen: SocketAddr,
) -> Result<BazelrcUpdateOutcome> {
    let target_url = format!("grpc://{rbe_listen}");
    let existing = if bazelrc_path.exists() {
        fs::read_to_string(bazelrc_path)
            .with_context(|| format!("failed to read {}", bazelrc_path.display()))?
    } else {
        String::new()
    };

    if existing.lines().any(|line| {
        let trimmed = line.trim();
        !trimmed.starts_with('#')
            && (trimmed.contains(&target_url)
                || trimmed.starts_with("build:cloud --remote_executor="))
    }) {
        return Ok(BazelrcUpdateOutcome::AlreadyConfigured);
    }

    let mut next = existing;
    if !next.is_empty() && !next.ends_with('\n') {
        next.push('\n');
    }
    if !next.is_empty() {
        next.push('\n');
    }
    next.push_str("# CloudBuild REAPI v2.2 RBE gateway\n");
    next.push_str(&format!("build:cloud --remote_executor={target_url}\n"));

    if let Some(parent) = bazelrc_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(bazelrc_path, next)
        .with_context(|| format!("failed to write {}", bazelrc_path.display()))?;
    Ok(BazelrcUpdateOutcome::Updated)
}

/// Detect `~/.bazelrc` or Bazel on `PATH` and optionally prompt the user to add `--config=cloud`.
pub fn maybe_configure_bazelrc(rbe_listen: SocketAddr, auto_yes: bool) -> Result<()> {
    let Some(bazelrc_path) = user_bazelrc_path() else {
        return Ok(());
    };
    let exists = bazelrc_path.exists();
    let has_bazel = bazel_on_path();

    if !auto_yes && !exists && !has_bazel {
        return Ok(());
    }

    let target_url = format!("grpc://{rbe_listen}");
    if exists
        && let Ok(contents) = fs::read_to_string(&bazelrc_path)
        && contents.lines().any(|line| {
            let trimmed = line.trim();
            !trimmed.starts_with('#')
                && (trimmed.contains(&target_url)
                    || trimmed.starts_with("build:cloud --remote_executor="))
        })
    {
        println!(
            "  bazelrc:    already configured ({})",
            bazelrc_path.display()
        );
        return Ok(());
    }

    let should_write = if auto_yes {
        true
    } else if io::stdin().is_terminal() {
        let detected = if exists {
            format!("Detected {}", bazelrc_path.display())
        } else {
            format!(
                "Detected Bazel on PATH (will create {})",
                bazelrc_path.display()
            )
        };
        print!("\n{detected}. Add `build:cloud --remote_executor={target_url}`? [y/N] ");
        let _ = io::stdout().flush();
        let mut answer = String::new();
        io::stdin().read_line(&mut answer)?;
        matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
    } else {
        println!(
            "  bazelrc:    not configured (re-run with `--configure-bazelrc` or add `build:cloud --remote_executor={target_url}` to {})",
            bazelrc_path.display()
        );
        false
    };

    if should_write {
        match ensure_bazelrc_configured(&bazelrc_path, rbe_listen)? {
            BazelrcUpdateOutcome::AlreadyConfigured => {
                println!(
                    "  bazelrc:    already configured ({})",
                    bazelrc_path.display()
                );
            }
            BazelrcUpdateOutcome::Updated => {
                println!(
                    "  bazelrc:    updated {} (use `bazel build --config=cloud //...`)",
                    bazelrc_path.display()
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bazelrc_update_is_idempotent_and_preserves_existing_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".bazelrc");
        fs::write(&path, "common --color=yes\n").unwrap();
        let addr: SocketAddr = "127.0.0.1:8980".parse().unwrap();

        let first = ensure_bazelrc_configured(&path, addr).unwrap();
        assert_eq!(first, BazelrcUpdateOutcome::Updated);
        let contents = fs::read_to_string(&path).unwrap();
        assert!(contents.contains("common --color=yes"));
        assert!(contents.contains("build:cloud --remote_executor=grpc://127.0.0.1:8980"));

        let second = ensure_bazelrc_configured(&path, addr).unwrap();
        assert_eq!(second, BazelrcUpdateOutcome::AlreadyConfigured);
        assert_eq!(fs::read_to_string(&path).unwrap(), contents);
    }
}
