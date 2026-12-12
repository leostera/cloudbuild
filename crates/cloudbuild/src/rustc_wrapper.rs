//! `rustc-wrapper` integration backed by the local CloudBuild REAPI v2.2 daemon (`grpc://127.0.0.1:8980`)
//! and Cloudflare R2 CAS (`/cas/{sha256}`, `/ac/{sha256}`).
//!
//! Enable in `~/.cargo/config.toml` or `.cargo/config.toml`:
//! ```toml
//! [build]
//! rustc-wrapper = "cloudbuild"
//! ```
//!
//! Fast-path probes (`-vV`, `--print=*`, `build.rs`, `proc-macro`, incremental sessions) execute
//! locally with ~1ms overhead. Cacheable crate compilations check R2 ActionCache via the local
//! daemon, restore `.rlib`/`.rmeta`/`.d` outputs on hit, and populate R2 CAS + AC on miss.
//! If the local daemon is not running or unreachable, compilation falls back silently to local `rustc`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow};
use cloudbuild_rbe::cas::{digest_of, sha256_hex};
use cloudbuild_rbe::proto::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
    GetActionResultRequest, OutputFile, UpdateActionResultRequest,
    action_cache_client::ActionCacheClient, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use cloudbuild_rbe::proto::google::bytestream::{
    ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};
use sha2::{Digest as Sha2Digest, Sha256};
use tonic::transport::{Channel, Endpoint};
use tracing::debug;

use crate::config::{Config, DEFAULT_RBE_LISTEN};

const MAX_INLINE_BATCH_BYTES: usize = 2 * 1024 * 1024;
const BYTESTREAM_CHUNK_BYTES: usize = 256 * 1024;
const MAX_SOURCE_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Returns `true` when `argv[1]` looks like Cargo invoking `cloudbuild` as `rustc-wrapper`
/// (e.g. `cloudbuild /path/to/rustc ...` or `cloudbuild rustc ...`).
pub fn is_rustc_wrapper_invocation(raw_args: &[String]) -> bool {
    let Some(first) = raw_args.get(1) else {
        return false;
    };
    if first == "rustc-wrapper" {
        return true;
    }
    let stem = Path::new(first)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    stem.eq_ignore_ascii_case("rustc")
        || stem.eq_ignore_ascii_case("clippy-driver")
        || stem.eq_ignore_ascii_case("miri")
}

/// Entrypoint for `rustc-wrapper` mode (`args` starts with the `rustc` path, e.g. `&raw_args[1..]`,
/// or after stripping leading `"rustc-wrapper"`).
pub async fn run_rustc_wrapper(raw_args: &[String]) -> Result<i32> {
    let rustc_and_args = if raw_args.first().map(String::as_str) == Some("rustc-wrapper") {
        &raw_args[1..]
    } else {
        raw_args
    };
    let Some((rustc_bin, args)) = rustc_and_args.split_first() else {
        anyhow::bail!("usage: cloudbuild rustc-wrapper <rustc> [args...]");
    };

    // Only cache plain `rustc`; pass `clippy-driver` / `miri` straight through.
    let driver_stem = Path::new(rustc_bin)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    if !driver_stem.eq_ignore_ascii_case("rustc") || wrapper_bypassed() {
        return run_local_rustc_passthrough(rustc_bin, args);
    }

    let Some(parsed) = parse_cacheable_rustc(args) else {
        return run_local_rustc_passthrough(rustc_bin, args);
    };

    let endpoint = resolve_rbe_endpoint();
    let Ok(channel) = connect_rbe_fast(&endpoint).await else {
        // Local daemon not running -> fall back silently to local rustc.
        return run_local_rustc_passthrough(rustc_bin, args);
    };

    let Ok(action_digest) = compute_action_digest(rustc_bin, args, &parsed) else {
        return run_local_rustc_passthrough(rustc_bin, args);
    };

    // 1. Check R2 ActionCache via local RBE daemon.
    if let Ok(Some(cached)) = fetch_cached_result(channel.clone(), &action_digest).await
        && restore_cached_outputs(channel.clone(), &parsed.out_dir, &cached)
            .await
            .is_ok()
    {
        debug!(crate_name = %parsed.crate_name, key = %action_digest.hash, "rustc-wrapper R2 HIT");
        let restored_bytes: u64 = cached
            .output_files
            .iter()
            .filter_map(|f| f.digest.as_ref().map(|d| d.size_bytes.max(0) as u64))
            .sum();
        crate::local_mesh::emit_local_event_bg(
            "cache",
            "ok",
            "rustc",
            format!("HIT {} ({})", parsed.crate_name, &action_digest.hash[..8]),
        );
        crate::local_mesh::emit_local_transfer(crate::local_mesh::TransferRecord {
            id: format!("rc-hit-{}", &action_digest.hash[..12]),
            ts_epoch_ms: 0,
            from: "cache".to_owned(),
            to: "local".to_owned(),
            kind: "cache".to_owned(),
            label: format!("rustc {}", parsed.crate_name),
            bytes: restored_bytes,
            total_bytes: Some(restored_bytes),
            duration_ms: 0,
            status: "done".to_owned(),
        })
        .await;
        if !cached.stdout_raw.is_empty() {
            let _ = std::io::stdout().write_all(&cached.stdout_raw);
        }
        if !cached.stderr_raw.is_empty() {
            let _ = std::io::stderr().write_all(&cached.stderr_raw);
        }
        return Ok(cached.exit_code);
    }

    // 2. Cache miss -> snapshot existing files in `--out-dir`, run local rustc, upload outputs!
    let before = snapshot_out_dir(&parsed.out_dir);
    let output = Command::new(rustc_bin)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .with_context(|| format!("failed to spawn rustc ({rustc_bin})"))?;

    if !output.stdout.is_empty() {
        let _ = std::io::stdout().write_all(&output.stdout);
    }
    if !output.stderr.is_empty() {
        let _ = std::io::stderr().write_all(&output.stderr);
    }

    let exit_code = output.status.code().unwrap_or(1);
    if exit_code == 0 {
        let produced = collect_produced_outputs(&parsed, &before);
        if !produced.is_empty()
            && store_outputs_in_cache(
                channel,
                &action_digest,
                &produced,
                &output.stdout,
                &output.stderr,
            )
            .await
            .is_ok()
        {
            let stored_bytes: u64 = produced.iter().map(|(_, data, _)| data.len() as u64).sum();
            crate::local_mesh::emit_local_event_bg(
                "cache",
                "info",
                "rustc",
                format!("STORE {} ({})", parsed.crate_name, &action_digest.hash[..8]),
            );
            crate::local_mesh::emit_local_transfer(crate::local_mesh::TransferRecord {
                id: format!("rc-put-{}", &action_digest.hash[..12]),
                ts_epoch_ms: 0,
                from: "local".to_owned(),
                to: "cache".to_owned(),
                kind: "cache".to_owned(),
                label: format!("rustc {}", parsed.crate_name),
                bytes: stored_bytes,
                total_bytes: Some(stored_bytes),
                duration_ms: 0,
                status: "done".to_owned(),
            })
            .await;
        }
    }

    Ok(exit_code)
}

fn wrapper_bypassed() -> bool {
    for var in ["CLOUDBUILD", "CARGO_CLOUD", "CLOUDBUILD_RUSTC_WRAPPER"] {
        if let Ok(val) = std::env::var(var)
            && matches!(
                val.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "local" | "off"
            )
        {
            return true;
        }
    }
    false
}

fn run_local_rustc_passthrough(rustc_bin: &str, args: &[String]) -> Result<i32> {
    let status = Command::new(rustc_bin)
        .args(args)
        .status()
        .with_context(|| format!("failed to spawn rustc ({rustc_bin})"))?;
    Ok(status.code().unwrap_or(1))
}

#[derive(Debug, Clone)]
struct ParsedRustc {
    crate_name: String,
    out_dir: PathBuf,
    root_rs: PathBuf,
    extra_filename: Option<String>,
    extern_paths: Vec<(String, PathBuf)>,
}

/// Parse `rustc` CLI args; returns `None` for non-cacheable probes, proc-macros, build scripts,
/// or incremental sessions.
fn parse_cacheable_rustc(args: &[String]) -> Option<ParsedRustc> {
    let mut crate_name: Option<String> = None;
    let mut out_dir: Option<PathBuf> = None;
    let mut root_rs: Option<PathBuf> = None;
    let mut extra_filename: Option<String> = None;
    let mut extern_paths: Vec<(String, PathBuf)> = Vec::new();
    let mut has_cacheable_emit = false;

    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        match a {
            "-vV" | "-V" | "--version" | "-h" | "--help" | "-" => return None,
            "--print" => return None,
            _ if a.starts_with("--print=") => return None,
            "--crate-name" => {
                crate_name = args.get(i + 1).cloned();
                i += 2;
                continue;
            }
            "--out-dir" => {
                out_dir = args.get(i + 1).map(PathBuf::from);
                i += 2;
                continue;
            }
            "--crate-type" => {
                if let Some(ct) = args.get(i + 1)
                    && ct == "proc-macro"
                {
                    return None;
                }
                i += 2;
                continue;
            }
            _ if a.starts_with("--crate-type=") => {
                if a.contains("proc-macro") {
                    return None;
                }
            }
            "--extern" => {
                if let Some(spec) = args.get(i + 1)
                    && let Some((name, path)) = spec.split_once('=')
                {
                    extern_paths.push((name.to_owned(), PathBuf::from(path)));
                }
                i += 2;
                continue;
            }
            "-C" => {
                if let Some(opt) = args.get(i + 1) {
                    if opt.starts_with("incremental=") {
                        // Incremental sessions maintain stateful dep-graphs on disk; never cache.
                        return None;
                    }
                    if let Some(ext) = opt.strip_prefix("extra-filename=") {
                        extra_filename = Some(ext.to_owned());
                    }
                }
                i += 2;
                continue;
            }
            _ if a.starts_with("-Cincremental=") => return None,
            _ if a.starts_with("-Cextra-filename=") => {
                extra_filename = a.strip_prefix("-Cextra-filename=").map(ToOwned::to_owned);
            }
            "--emit" => {
                if let Some(e) = args.get(i + 1)
                    && (e.contains("link") || e.contains("metadata"))
                {
                    has_cacheable_emit = true;
                }
                i += 2;
                continue;
            }
            _ if a.starts_with("--emit=") => {
                if a.contains("link") || a.contains("metadata") {
                    has_cacheable_emit = true;
                }
            }
            "-L"
            | "--cfg"
            | "--check-cfg"
            | "--edition"
            | "--error-format"
            | "--json"
            | "--target"
            | "--cap-lints"
            | "--remap-path-prefix"
            | "-o"
            | "-A"
            | "-W"
            | "-D"
            | "-F" => {
                i += 2;
                continue;
            }
            _ => {
                if !a.starts_with('-') && a.ends_with(".rs") {
                    root_rs = Some(PathBuf::from(a));
                }
            }
        }
        i += 1;
    }

    if !has_cacheable_emit {
        return None;
    }
    let crate_name = crate_name?;
    if crate_name == "build_script_build" || crate_name == "___" {
        return None;
    }
    let out_dir = out_dir?;
    let root_rs = root_rs?;
    if !root_rs.is_file() {
        return None;
    }

    Some(ParsedRustc {
        crate_name,
        out_dir,
        root_rs,
        extra_filename,
        extern_paths,
    })
}

fn rustc_version_signature(rustc_bin: &str) -> Result<String> {
    let meta = fs::metadata(rustc_bin).ok();
    let stamp_key = match meta {
        Some(m) => {
            let mtime = m
                .modified()
                .ok()
                .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            format!("{}-{}-{}", sha256_hex(rustc_bin.as_bytes()), m.len(), mtime)
        }
        None => sha256_hex(rustc_bin.as_bytes()),
    };
    let cache_file =
        std::env::temp_dir().join(format!("cloudbuild-rustc-vv-{}.txt", &stamp_key[..16]));
    if let Ok(cached) = fs::read_to_string(&cache_file)
        && !cached.is_empty()
    {
        return Ok(cached);
    }
    let out = Command::new(rustc_bin)
        .arg("-vV")
        .output()
        .context("failed to query rustc -vV")?;
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let _ = fs::write(&cache_file, &text);
    Ok(text)
}

fn compute_action_digest(rustc_bin: &str, args: &[String], parsed: &ParsedRustc) -> Result<Digest> {
    let mut hasher = Sha256::new();
    hasher.update(b"cloudbuild-rustc-wrapper-v1\0");
    hasher.update(rustc_version_signature(rustc_bin)?.as_bytes());
    hasher.update(b"\0args\0");

    // Hash normalized args (exclude machine-specific `--out-dir` & `-L` & `--extern` absolute paths
    // because extern contents are hashed directly below).
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        match a {
            "--out-dir" | "-L" | "--extern" => {
                i += 2;
                continue;
            }
            _ => {
                if Path::new(a) == parsed.root_rs {
                    hasher.update(b"<ROOT_RS>\0");
                } else {
                    hasher.update(a.as_bytes());
                    hasher.update(b"\0");
                }
            }
        }
        i += 1;
    }

    // Hash critical Cargo env vars that affect `env!()` / `option_env!()` / proc-macro outputs.
    hasher.update(b"\0env\0");
    for (k, v) in std::env::vars() {
        if k.starts_with("CARGO_PKG_")
            || k.starts_with("CARGO_FEATURE_")
            || k.starts_with("CARGO_CFG_")
            || k == "PROFILE"
            || k == "OPT_LEVEL"
            || k == "DEBUG"
            || k == "TARGET"
        {
            hasher.update(k.as_bytes());
            hasher.update(b"=");
            hasher.update(v.as_bytes());
            hasher.update(b"\0");
        }
    }

    // Hash every `--extern name=path` artifact by content.
    hasher.update(b"\0externs\0");
    let mut sorted_externs = parsed.extern_paths.clone();
    sorted_externs.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, path) in &sorted_externs {
        let bytes = fs::read(path)
            .with_context(|| format!("failed to read extern {name} at {}", path.display()))?;
        hasher.update(name.as_bytes());
        hasher.update(b"=");
        hasher.update(sha256_hex(&bytes).as_bytes());
        hasher.update(b"\0");
    }

    // Hash all source files under the crate's source directory (covers `mod ...` and `include!`).
    hasher.update(b"\0sources\0");
    let src_root = parsed
        .root_rs
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    hash_directory_contents(&src_root, &mut hasher)?;

    // Also hash OUT_DIR contents if Cargo passed one (covers build.rs generated Rust files).
    if let Ok(out_dir_env) = std::env::var("OUT_DIR") {
        let p = PathBuf::from(out_dir_env);
        if p.is_dir() {
            hasher.update(b"\0out_dir\0");
            hash_directory_contents(&p, &mut hasher)?;
        }
    }

    let hex = format!("{:x}", hasher.finalize());
    Ok(Digest {
        hash: hex,
        size_bytes: 0,
    })
}

fn hash_directory_contents(root: &Path, hasher: &mut Sha256) -> Result<()> {
    let mut files = Vec::new();
    collect_files_rec(root, root, &mut files)?;
    files.sort();
    for (rel, full) in files {
        let meta = fs::metadata(&full)?;
        if meta.len() > MAX_SOURCE_FILE_BYTES {
            anyhow::bail!("source file {} exceeds cacheable limit", full.display());
        }
        let bytes = fs::read(&full)?;
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        hasher.update(sha256_hex(&bytes).as_bytes());
        hasher.update(b"\0");
    }
    Ok(())
}

fn collect_files_rec(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    let entries = fs::read_dir(dir)?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if matches!(name, ".git" | "target" | "node_modules") {
            continue;
        }
        if meta.is_dir() {
            collect_files_rec(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            out.push((rel, path));
        }
    }
    Ok(())
}

fn resolve_rbe_endpoint() -> String {
    if let Ok(ep) = std::env::var("CLOUDBUILD_RBE_ENDPOINT")
        && !ep.trim().is_empty()
    {
        return ep;
    }
    let listen = Config::load()
        .ok()
        .and_then(|c| c.rbe)
        .filter(|r| r.enabled)
        .map(|r| r.listen)
        .unwrap_or_else(|| DEFAULT_RBE_LISTEN.to_owned());
    if listen.starts_with("http://") || listen.starts_with("https://") {
        listen
    } else {
        format!("http://{listen}")
    }
}

async fn connect_rbe_fast(endpoint: &str) -> Result<Channel> {
    let ep = Endpoint::from_shared(endpoint.to_owned())?
        .connect_timeout(Duration::from_millis(200))
        .timeout(Duration::from_secs(30));
    Ok(ep.connect().await?)
}

async fn fetch_cached_result(
    channel: Channel,
    action_digest: &Digest,
) -> Result<Option<ActionResult>> {
    let mut ac = ActionCacheClient::new(channel);
    match ac
        .get_action_result(GetActionResultRequest {
            instance_name: String::new(),
            action_digest: Some(action_digest.clone()),
            inline_stdout: true,
            inline_stderr: true,
            inline_output_files: Vec::new(),
            digest_function: 1,
        })
        .await
    {
        Ok(resp) => Ok(Some(resp.into_inner())),
        Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
        Err(e) => Err(anyhow!("ActionCache error: {e}")),
    }
}

async fn restore_cached_outputs(
    channel: Channel,
    out_dir: &Path,
    cached: &ActionResult,
) -> Result<()> {
    fs::create_dir_all(out_dir)?;
    let mut small_digests = Vec::new();
    let mut large_files = Vec::new();

    for f in &cached.output_files {
        let d = f
            .digest
            .clone()
            .ok_or_else(|| anyhow!("cached OutputFile missing digest"))?;
        if (d.size_bytes as usize) <= MAX_INLINE_BATCH_BYTES {
            small_digests.push((f, d));
        } else {
            large_files.push((f, d));
        }
    }

    if !small_digests.is_empty() {
        let mut cas = ContentAddressableStorageClient::new(channel.clone())
            .max_decoding_message_size(64 * 1024 * 1024);
        let resp = cas
            .batch_read_blobs(BatchReadBlobsRequest {
                instance_name: String::new(),
                digests: small_digests.iter().map(|(_, d)| d.clone()).collect(),
                acceptable_compressors: Vec::new(),
                digest_function: 1,
            })
            .await?
            .into_inner();
        for ((out_file, _), blob_resp) in small_digests.into_iter().zip(resp.responses) {
            if blob_resp.status.as_ref().map(|s| s.code).unwrap_or(1) != 0 {
                anyhow::bail!("missing cached output blob for {}", out_file.path);
            }
            write_output_file(
                out_dir,
                &out_file.path,
                &blob_resp.data,
                out_file.is_executable,
            )?;
        }
    }

    if !large_files.is_empty() {
        let mut bs = ByteStreamClient::new(channel).max_decoding_message_size(64 * 1024 * 1024);
        for (out_file, d) in large_files {
            let mut stream = bs
                .read(ReadRequest {
                    resource_name: format!("blobs/{}/{}", d.hash, d.size_bytes),
                    read_offset: 0,
                    read_limit: 0,
                })
                .await?
                .into_inner();
            let mut data = Vec::with_capacity(d.size_bytes.max(0) as usize);
            while let Some(chunk) = stream.message().await? {
                data.extend_from_slice(&chunk.data);
            }
            write_output_file(out_dir, &out_file.path, &data, out_file.is_executable)?;
        }
    }

    Ok(())
}

fn write_output_file(out_dir: &Path, filename: &str, bytes: &[u8], executable: bool) -> Result<()> {
    let dest = out_dir.join(filename);
    let tmp = out_dir.join(format!(".{filename}.cb-tmp-{}", std::process::id()));
    fs::write(&tmp, bytes)?;
    #[cfg(unix)]
    if executable {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755));
    }
    #[cfg(not(unix))]
    let _ = executable;
    fs::rename(&tmp, &dest)?;
    Ok(())
}

fn snapshot_out_dir(out_dir: &Path) -> BTreeMap<String, (u64, Option<SystemTime>)> {
    let mut map = BTreeMap::new();
    let Ok(entries) = fs::read_dir(out_dir) else {
        return map;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if let Ok(meta) = fs::metadata(&path)
            && meta.is_file()
            && let Some(name) = path.file_name().and_then(|s| s.to_str())
        {
            map.insert(name.to_owned(), (meta.len(), meta.modified().ok()));
        }
    }
    map
}

fn collect_produced_outputs(
    parsed: &ParsedRustc,
    before: &BTreeMap<String, (u64, Option<SystemTime>)>,
) -> Vec<(String, Vec<u8>, bool)> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(&parsed.out_dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        // Match files belonging to this crate (extra-filename suffix or crate_name stem) that
        // were newly created or modified during this rustc invocation.
        let belongs = match &parsed.extra_filename {
            Some(ext) if !ext.is_empty() => name.contains(ext),
            _ => name.contains(&parsed.crate_name),
        };
        if !belongs {
            continue;
        }
        let changed = match before.get(name) {
            None => true,
            Some((prev_len, prev_mtime)) => {
                *prev_len != meta.len() || *prev_mtime != meta.modified().ok()
            }
        };
        if !changed {
            continue;
        }
        if let Ok(bytes) = fs::read(&path) {
            #[cfg(unix)]
            let exec = {
                use std::os::unix::fs::PermissionsExt;
                meta.permissions().mode() & 0o111 != 0
            };
            #[cfg(not(unix))]
            let exec = name.ends_with(".exe");
            out.push((name.to_owned(), bytes, exec));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

async fn store_outputs_in_cache(
    channel: Channel,
    action_digest: &Digest,
    produced: &[(String, Vec<u8>, bool)],
    stdout: &[u8],
    stderr: &[u8],
) -> Result<()> {
    let mut cas = ContentAddressableStorageClient::new(channel.clone())
        .max_encoding_message_size(64 * 1024 * 1024);

    let mut all_digests = Vec::new();
    let mut file_digests = Vec::with_capacity(produced.len());
    for (name, bytes, exec) in produced {
        let d = digest_of(bytes);
        all_digests.push(d.clone());
        file_digests.push((name.clone(), d, bytes.as_slice(), *exec));
    }

    let missing_resp = cas
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: all_digests,
            digest_function: 1,
        })
        .await?
        .into_inner();
    let missing_hashes: BTreeSet<String> = missing_resp
        .missing_blob_digests
        .into_iter()
        .map(|d| d.hash)
        .collect();

    // Upload missing blobs (small via BatchUpdateBlobs, large via ByteStream.Write).
    let mut batch_reqs = Vec::new();
    let mut large_uploads = Vec::new();
    for (_name, d, bytes, _exec) in &file_digests {
        if !missing_hashes.contains(&d.hash) {
            continue;
        }
        if bytes.len() <= MAX_INLINE_BATCH_BYTES {
            batch_reqs.push(batch_update_blobs_request::Request {
                digest: Some(d.clone()),
                data: bytes.to_vec(),
                compressor: 0,
            });
        } else {
            large_uploads.push((d.clone(), *bytes));
        }
    }

    if !batch_reqs.is_empty() {
        cas.batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: batch_reqs,
            digest_function: 1,
        })
        .await?;
    }

    if !large_uploads.is_empty() {
        let mut bs =
            ByteStreamClient::new(channel.clone()).max_encoding_message_size(64 * 1024 * 1024);
        for (d, bytes) in large_uploads {
            let res_name = format!(
                "uploads/rustc-{}/blobs/{}/{}",
                std::process::id(),
                d.hash,
                d.size_bytes
            );
            let mut chunks = Vec::new();
            let mut offset = 0i64;
            for (idx, chunk) in bytes.chunks(BYTESTREAM_CHUNK_BYTES).enumerate() {
                let finish = (offset as usize + chunk.len()) >= bytes.len();
                chunks.push(WriteRequest {
                    resource_name: if idx == 0 {
                        res_name.clone()
                    } else {
                        String::new()
                    },
                    write_offset: offset,
                    finish_write: finish,
                    data: chunk.to_vec(),
                });
                offset += chunk.len() as i64;
            }
            bs.write(tokio_stream::iter(chunks)).await?;
        }
    }

    // Commit ActionResult to R2 ActionCache AFTER all output blobs are durably stored in CAS.
    let output_files: Vec<OutputFile> = file_digests
        .into_iter()
        .map(|(path, d, _, is_executable)| OutputFile {
            path,
            digest: Some(d),
            is_executable,
            contents: Vec::new(),
            node_properties: None,
        })
        .collect();

    let mut ac = ActionCacheClient::new(channel);
    ac.update_action_result(UpdateActionResultRequest {
        instance_name: String::new(),
        action_digest: Some(action_digest.clone()),
        action_result: Some(ActionResult {
            output_files,
            exit_code: 0,
            stdout_raw: stdout.to_vec(),
            stderr_raw: stderr.to_vec(),
            ..Default::default()
        }),
        results_cache_policy: None,
        digest_function: 1,
    })
    .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_rustc_wrapper_invocation_patterns() {
        assert!(is_rustc_wrapper_invocation(&[
            "cloudbuild".into(),
            "/Users/me/.rustup/toolchains/stable/bin/rustc".into(),
            "-vV".into()
        ]));
        assert!(is_rustc_wrapper_invocation(&[
            "cloudbuild".into(),
            "rustc-wrapper".into(),
            "rustc".into(),
        ]));
        assert!(!is_rustc_wrapper_invocation(&[
            "cloudbuild".into(),
            "status".into()
        ]));
        assert!(!is_rustc_wrapper_invocation(&[
            "cloudbuild".into(),
            "build".into()
        ]));
    }

    #[test]
    fn skips_probes_proc_macros_build_scripts_and_incremental() {
        assert!(parse_cacheable_rustc(&["-vV".into()]).is_none());
        assert!(parse_cacheable_rustc(&["--print=cfg".into()]).is_none());

        let tmp = tempfile::tempdir().unwrap();
        let lib_rs = tmp.path().join("lib.rs");
        fs::write(&lib_rs, "pub fn hi() {}").unwrap();

        let base = vec![
            "--crate-name".into(),
            "demo".into(),
            "--emit=dep-info,metadata,link".into(),
            "--out-dir".into(),
            tmp.path().display().to_string(),
            lib_rs.display().to_string(),
        ];
        assert!(parse_cacheable_rustc(&base).is_some());

        let mut with_inc = base.clone();
        with_inc.extend(["-C".into(), "incremental=/tmp/inc".into()]);
        assert!(parse_cacheable_rustc(&with_inc).is_none());

        let mut with_pm = base.clone();
        with_pm.extend(["--crate-type".into(), "proc-macro".into()]);
        assert!(parse_cacheable_rustc(&with_pm).is_none());
    }
}
