//! Content-Addressable Storage (CAS) and Action Cache (AC) backed by CloudBuild's
//! Cloudflare R2 HTTP Remote Cache (`/cas/{sha256}` and `/ac/{sha256}`).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use http::{HeaderName, HeaderValue, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use sha2::{Digest as Sha2Digest, Sha256};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, warn};

use crate::proto::build::bazel::remote::execution::v2::Digest;

/// SHA-256 digest of the empty byte string `""`.
pub const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

const MAX_INLINE_CACHE_BLOB: usize = 2 * 1024 * 1024;
const MAX_INLINE_CACHE_TOTAL: usize = 64 * 1024 * 1024;

pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    let out = h.finalize();
    let mut s = String::with_capacity(64);
    for b in out {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

pub fn digest_of(data: &[u8]) -> Digest {
    Digest {
        hash: sha256_hex(data),
        size_bytes: data.len() as i64,
    }
}

pub fn validate_digest(d: &Digest) -> Result<()> {
    if d.size_bytes < 0 {
        bail!("negative digest size_bytes: {}", d.size_bytes);
    }
    if d.hash.len() != 64 || !d.hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid sha256 digest hash: {:?}", d.hash);
    }
    Ok(())
}

pub fn verify_bytes_match_digest(d: &Digest, data: &[u8]) -> Result<()> {
    validate_digest(d)?;
    if data.len() as i64 != d.size_bytes {
        bail!(
            "digest size mismatch for {}: declared {}, got {}",
            d.hash,
            d.size_bytes,
            data.len()
        );
    }
    let actual = sha256_hex(data);
    if !actual.eq_ignore_ascii_case(&d.hash) {
        bail!(
            "sha256 digest mismatch: expected {}, got {}",
            d.hash,
            actual
        );
    }
    Ok(())
}

#[async_trait]
pub trait CasStore: Send + Sync {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool>;
    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>>;
    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()>;

    async fn get_ac(&self, action_hash: &str) -> Result<Option<Bytes>>;
    async fn put_ac(&self, action_hash: &str, data: Bytes) -> Result<()>;

    async fn find_missing(&self, digests: Vec<Digest>) -> Result<Vec<Digest>> {
        let results = stream::iter(digests)
            .map(|d| async move {
                if d.size_bytes == 0 && d.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
                    return Ok((d, true));
                }
                let ok = self.contains_cas(&d).await?;
                Ok::<_, anyhow::Error>((d, ok))
            })
            .buffer_unordered(64)
            .collect::<Vec<_>>()
            .await;

        let mut missing = Vec::new();
        for res in results {
            let (d, exists) = res?;
            if !exists {
                missing.push(d);
            }
        }
        Ok(missing)
    }
}

/// Configuration for [`HttpR2Cas`] pointing at a deployed `cloudbuild-worker`, `cloudbuild serve`,
/// or a peer `storage` / `relay` node (RFD 0005).
#[derive(Debug, Clone)]
pub struct HttpR2CasConfig {
    pub base_url: String,
    pub bearer_token: Option<String>,
    pub cf_access_client_id: Option<String>,
    pub cf_access_client_secret: Option<String>,
    /// Optional TCP connect timeout in milliseconds (e.g. 250ms for LAN peers, 5000ms for R2).
    pub connect_timeout_ms: Option<u64>,
    /// Optional `X-CloudBuild-Relay-Hops` header value propagated across relay hops.
    pub relay_hops: Option<String>,
}

struct LocalBlobCache {
    known_present: HashSet<String>,
    blobs: HashMap<String, Bytes>,
    total_bytes: usize,
}

impl LocalBlobCache {
    fn new() -> Self {
        let mut known_present = HashSet::new();
        known_present.insert(EMPTY_SHA256.to_owned());
        Self {
            known_present,
            blobs: HashMap::new(),
            total_bytes: 0,
        }
    }

    fn insert_blob(&mut self, hash: String, data: Bytes) {
        self.known_present.insert(hash.clone());
        if data.len() > MAX_INLINE_CACHE_BLOB {
            return;
        }
        if self.blobs.contains_key(&hash) {
            return;
        }
        if self.total_bytes + data.len() > MAX_INLINE_CACHE_TOTAL {
            self.blobs.clear();
            self.total_bytes = 0;
        }
        self.total_bytes += data.len();
        self.blobs.insert(hash, data);
    }
}

/// HTTP/HTTPS CAS + Action Cache client talking to CloudBuild's `/cas/{sha256}` & `/ac/{sha256}`.
pub struct HttpR2Cas {
    cfg: HttpR2CasConfig,
    cache: Arc<RwLock<LocalBlobCache>>,
}

impl HttpR2Cas {
    pub fn new(cfg: HttpR2CasConfig) -> Self {
        Self {
            cfg,
            cache: Arc::new(RwLock::new(LocalBlobCache::new())),
        }
    }

    async fn send(&self, method: Method, path: &str, body: Bytes) -> Result<(StatusCode, Bytes)> {
        let base = self.cfg.base_url.trim_end_matches('/');
        let full_url = format!("{base}{path}");
        let uri: Uri = full_url
            .parse()
            .with_context(|| format!("invalid CAS URL {full_url:?}"))?;
        let scheme = uri.scheme_str().unwrap_or("http");
        let host = uri
            .host()
            .ok_or_else(|| anyhow!("missing host in CAS URL {full_url:?}"))?
            .to_owned();
        let port = uri
            .port_u16()
            .unwrap_or(if scheme == "https" { 443 } else { 80 });
        let authority = uri
            .authority()
            .map(|a| a.as_str().to_owned())
            .unwrap_or_else(|| format!("{host}:{port}"));
        let path_and_query = uri
            .path_and_query()
            .map(|pq| pq.as_str().to_owned())
            .unwrap_or_else(|| "/".to_owned());

        let is_head = method == Method::HEAD;
        let mut req_builder = Request::builder()
            .method(method)
            .uri(&path_and_query)
            .header(http::header::HOST, &authority);

        if let Some(tok) = &self.cfg.bearer_token {
            req_builder = req_builder.header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {tok}"))?,
            );
        }
        if let Some(id) = &self.cfg.cf_access_client_id {
            req_builder = req_builder.header(
                HeaderName::from_static("cf-access-client-id"),
                HeaderValue::from_str(id)?,
            );
        }
        if let Some(secret) = &self.cfg.cf_access_client_secret {
            req_builder = req_builder.header(
                HeaderName::from_static("cf-access-client-secret"),
                HeaderValue::from_str(secret)?,
            );
        }
        if let Some(hops) = &self.cfg.relay_hops {
            req_builder = req_builder.header(
                HeaderName::from_static("x-cloudbuild-relay-hops"),
                HeaderValue::from_str(hops)?,
            );
        }

        let req = req_builder.body(Full::new(body))?;
        let connect_timeout = Duration::from_millis(self.cfg.connect_timeout_ms.unwrap_or(5_000));
        let request_timeout = if is_head {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(20)
        };
        let tcp = tokio::time::timeout(connect_timeout, TcpStream::connect((host.as_str(), port)))
            .await
            .with_context(|| format!("timed out connecting to {host}:{port}"))?
            .with_context(|| format!("failed to connect to {host}:{port}"))?;

        let (status, bytes) = tokio::time::timeout(request_timeout, async {
            let resp = if scheme == "https" {
                let connector = native_tls::TlsConnector::new()?;
                let connector = tokio_native_tls::TlsConnector::from(connector);
                let tls = connector
                    .connect(&host, tcp)
                    .await
                    .with_context(|| format!("TLS handshake failed with {host}"))?;
                let (mut sender, conn) =
                    hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.send_request(req).await?
            } else {
                let (mut sender, conn) =
                    hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.send_request(req).await?
            };

            let status = resp.status();
            let bytes = resp.into_body().collect().await?.to_bytes();
            Ok::<_, anyhow::Error>((status, bytes))
        })
        .await
        .with_context(|| format!("timed out waiting for CAS response from {host}:{port}"))??;
        Ok((status, bytes))
    }
}

#[async_trait]
impl CasStore for HttpR2Cas {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(true);
        }
        {
            let guard = self.cache.read().await;
            if guard.known_present.contains(&hash) {
                return Ok(true);
            }
        }
        let (status, _) = self
            .send(Method::HEAD, &format!("/cas/{hash}"), Bytes::new())
            .await?;
        if status.is_success() {
            self.cache.write().await.known_present.insert(hash);
            Ok(true)
        } else if status == StatusCode::NOT_FOUND {
            Ok(false)
        } else {
            bail!("CAS HEAD /cas/{hash} returned HTTP {status}");
        }
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(Some(Bytes::new()));
        }
        {
            let guard = self.cache.read().await;
            if let Some(b) = guard.blobs.get(&hash) {
                return Ok(Some(b.clone()));
            }
        }
        let (status, body) = self
            .send(Method::GET, &format!("/cas/{hash}"), Bytes::new())
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            bail!("CAS GET /cas/{hash} returned HTTP {status}");
        }
        verify_bytes_match_digest(digest, &body)?;
        self.cache.write().await.insert_blob(hash, body.clone());
        Ok(Some(body))
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        verify_bytes_match_digest(digest, &data)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(());
        }
        let (status, body) = self
            .send(Method::PUT, &format!("/cas/{hash}"), data.clone())
            .await?;
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&body);
            bail!("CAS PUT /cas/{hash} returned HTTP {status}: {msg}");
        }
        self.cache.write().await.insert_blob(hash, data);
        Ok(())
    }

    async fn get_ac(&self, action_hash: &str) -> Result<Option<Bytes>> {
        let hash = action_hash.to_ascii_lowercase();
        let (status, body) = self
            .send(Method::GET, &format!("/ac/{hash}"), Bytes::new())
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            bail!("AC GET /ac/{hash} returned HTTP {status}");
        }
        Ok(Some(body))
    }

    async fn put_ac(&self, action_hash: &str, data: Bytes) -> Result<()> {
        let hash = action_hash.to_ascii_lowercase();
        let (status, body) = self.send(Method::PUT, &format!("/ac/{hash}"), data).await?;
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&body);
            bail!("AC PUT /ac/{hash} returned HTTP {status}: {msg}");
        }
        Ok(())
    }
}

/// Pure in-memory CAS + AC store for deterministic tests.
#[derive(Default)]
pub struct MemoryCas {
    cas: RwLock<HashMap<String, Bytes>>,
    ac: RwLock<HashMap<String, Bytes>>,
}

impl MemoryCas {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl CasStore for MemoryCas {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(true);
        }
        Ok(self.cas.read().await.contains_key(&hash))
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(Some(Bytes::new()));
        }
        Ok(self.cas.read().await.get(&hash).cloned())
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        verify_bytes_match_digest(digest, &data)?;
        let hash = digest.hash.to_ascii_lowercase();
        self.cas.write().await.insert(hash, data);
        Ok(())
    }

    async fn get_ac(&self, action_hash: &str) -> Result<Option<Bytes>> {
        Ok(self
            .ac
            .read()
            .await
            .get(&action_hash.to_ascii_lowercase())
            .cloned())
    }

    async fn put_ac(&self, action_hash: &str, data: Bytes) -> Result<()> {
        self.ac
            .write()
            .await
            .insert(action_hash.to_ascii_lowercase(), data);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RFD 0005: Persistent Verified Disk CAS + LRU Eviction (`DiskCasStore`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskCasStats {
    pub cas_files: u64,
    pub ac_files: u64,
    pub used_bytes: u64,
    pub max_bytes: u64,
}

/// Verified, crash-safe local disk CAS (`/cas/<2>/<sha256>`) and ActionCache (`/ac/<2>/<sha256>`)
/// with atomic temp-file writes and LRU byte-quota eviction.
pub struct DiskCasStore {
    root: PathBuf,
    max_bytes: u64,
    tmp_seq: AtomicU64,
    evict_lock: Arc<Mutex<()>>,
    bytes_since_evict: AtomicU64,
    last_evict_at: std::sync::Mutex<Option<Instant>>,
}

impl DiskCasStore {
    pub fn open(root: impl Into<PathBuf>, max_bytes: u64) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(root.join("cas"))
            .with_context(|| format!("creating CAS dir {}", root.join("cas").display()))?;
        fs::create_dir_all(root.join("ac"))
            .with_context(|| format!("creating AC dir {}", root.join("ac").display()))?;
        Ok(Self {
            root,
            max_bytes,
            tmp_seq: AtomicU64::new(1),
            evict_lock: Arc::new(Mutex::new(())),
            bytes_since_evict: AtomicU64::new(0),
            last_evict_at: std::sync::Mutex::new(None),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    fn validate_hex64(hash: &str) -> Result<String> {
        let lower = hash.to_ascii_lowercase();
        if lower.len() != 64 || !lower.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!("invalid sha256 hash: {hash:?}");
        }
        Ok(lower)
    }

    fn blob_path(&self, bucket: &str, hash: &str) -> PathBuf {
        self.root.join(bucket).join(&hash[..2]).join(hash)
    }

    fn atomic_write_path(dest: &Path, tmp_seq: u64, data: &[u8]) -> Result<()> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let pid = std::process::id();
        let tmp = dest.with_extension(format!("tmp-{pid}-{tmp_seq}"));
        if let Err(err) = fs::write(&tmp, data) {
            if err.kind() == std::io::ErrorKind::NotFound
                && let Some(parent) = dest.parent()
            {
                let _ = fs::create_dir_all(parent);
                fs::write(&tmp, data)
                    .with_context(|| format!("writing temp blob {}", tmp.display()))?;
            } else {
                let _ = fs::remove_file(&tmp);
                return Err(err).with_context(|| format!("writing temp blob {}", tmp.display()));
            }
        }
        if let Err(err) = fs::rename(&tmp, dest) {
            let _ = fs::remove_file(&tmp);
            // Content-addressed blob already materialized concurrently by another writer.
            if dest.is_file() {
                return Ok(());
            }
            return Err(err).with_context(|| format!("renaming temp blob to {}", dest.display()));
        }
        Ok(())
    }

    async fn atomic_write_async(&self, dest: PathBuf, data: Bytes) -> Result<()> {
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        if data.len() < 64 * 1024 {
            Self::atomic_write_path(&dest, seq, &data)
        } else {
            tokio::task::spawn_blocking(move || Self::atomic_write_path(&dest, seq, &data))
                .await
                .context("disk CAS write task panicked")?
        }
    }

    /// Schedule a background LRU quota sweep at most once every 30s or 128 MiB written.
    /// Never blocks the caller's gRPC/HTTP write path.
    fn maybe_schedule_eviction(&self, written_bytes: u64) {
        if self.max_bytes == 0 {
            return;
        }
        let acc = self
            .bytes_since_evict
            .fetch_add(written_bytes, Ordering::Relaxed)
            .saturating_add(written_bytes);
        let due_by_bytes = acc >= 128 * 1024 * 1024 || acc >= self.max_bytes / 4;
        let due_by_time = self
            .last_evict_at
            .lock()
            .map(|g| g.is_none_or(|t| t.elapsed() >= Duration::from_secs(30)))
            .unwrap_or(false);
        if !due_by_bytes && !due_by_time {
            return;
        }
        let Ok(guard) = Arc::clone(&self.evict_lock).try_lock_owned() else {
            return;
        };
        self.bytes_since_evict.store(0, Ordering::Relaxed);
        if let Ok(mut g) = self.last_evict_at.lock() {
            *g = Some(Instant::now());
        }
        let root = self.root.clone();
        let max_bytes = self.max_bytes;
        tokio::spawn(async move {
            let _guard = guard;
            let _ = tokio::task::spawn_blocking(move || {
                let _ = enforce_quota_in_dir(&root, max_bytes);
            })
            .await;
        });
    }

    /// Touch file mtime on read hits so LRU eviction retains hot blobs.
    fn touch_mtime(path: &Path) {
        if let Ok(file) = fs::OpenOptions::new().write(true).open(path) {
            let _ = file.set_modified(SystemTime::now());
        }
    }

    /// Inspect current file count and disk usage of this CAS directory.
    pub fn stats(&self) -> DiskCasStats {
        let mut stats = DiskCasStats {
            max_bytes: self.max_bytes,
            ..Default::default()
        };
        for (bucket, is_cas) in [("cas", true), ("ac", false)] {
            let entries = collect_disk_entries(&self.root.join(bucket));
            for e in entries {
                stats.used_bytes = stats.used_bytes.saturating_add(e.len);
                if is_cas {
                    stats.cas_files += 1;
                } else {
                    stats.ac_files += 1;
                }
            }
        }
        stats
    }

    /// Enforce `used_bytes <= max_bytes` by evicting oldest entries by `mtime` down to 90% of cap.
    pub fn enforce_quota_sync(&self) -> Result<u64> {
        enforce_quota_in_dir(&self.root, self.max_bytes)
    }

    /// Put a CAS blob by hex SHA-256 (used by HTTP storage/relay servers too).
    pub async fn put_cas_raw(&self, sha256: &str, data: Bytes) -> Result<()> {
        let hash = Self::validate_hex64(sha256)?;
        let digest = Digest {
            hash: hash.clone(),
            size_bytes: data.len() as i64,
        };
        self.put_cas(&digest, data).await
    }

    /// Get a CAS blob by hex SHA-256, verifying SHA-256 integrity on read.
    pub async fn get_cas_raw(&self, sha256: &str) -> Result<Option<Bytes>> {
        let hash = Self::validate_hex64(sha256)?;
        if hash == EMPTY_SHA256 {
            return Ok(Some(Bytes::new()));
        }
        let path = self.blob_path("cas", &hash);
        if !path.exists() {
            return Ok(None);
        }
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if !sha256_hex(&bytes).eq_ignore_ascii_case(&hash) {
            warn!(hash = %hash, path = %path.display(), "evicting corrupted CAS blob from disk");
            let _ = fs::remove_file(&path);
            return Ok(None);
        }
        Self::touch_mtime(&path);
        Ok(Some(Bytes::from(bytes)))
    }

    /// Check whether a CAS blob exists on disk.
    pub async fn contains_cas_raw(&self, sha256: &str) -> Result<bool> {
        let hash = Self::validate_hex64(sha256)?;
        if hash == EMPTY_SHA256 {
            return Ok(true);
        }
        Ok(self.blob_path("cas", &hash).is_file())
    }
}

struct DiskEntry {
    path: PathBuf,
    len: u64,
    mtime: SystemTime,
}

fn enforce_quota_in_dir(root: &Path, max_bytes: u64) -> Result<u64> {
    if max_bytes == 0 {
        return Ok(0);
    }
    let mut entries = collect_disk_entries(&root.join("cas"));
    entries.extend(collect_disk_entries(&root.join("ac")));
    let mut total: u64 = entries.iter().map(|e| e.len).sum();
    if total <= max_bytes {
        return Ok(0);
    }
    // Sort oldest mtime first (LRU).
    entries.sort_by_key(|e| e.mtime);
    let target = (max_bytes * 9) / 10;
    let mut evicted_bytes = 0u64;
    for entry in entries {
        if total <= target {
            break;
        }
        if fs::remove_file(&entry.path).is_ok() {
            total = total.saturating_sub(entry.len);
            evicted_bytes = evicted_bytes.saturating_add(entry.len);
        }
    }
    Ok(evicted_bytes)
}

fn collect_disk_entries(dir: &Path) -> Vec<DiskEntry> {
    let mut out = Vec::new();
    let Ok(shards) = fs::read_dir(dir) else {
        return out;
    };
    for shard in shards.flatten() {
        let shard_path = shard.path();
        if !shard_path.is_dir() {
            continue;
        }
        let Ok(files) = fs::read_dir(&shard_path) else {
            continue;
        };
        for file in files.flatten() {
            let p = file.path();
            if p.extension().is_some() {
                // Skip in-flight `.tmp-*` files.
                continue;
            }
            if let Ok(meta) = file.metadata()
                && meta.is_file()
            {
                out.push(DiskEntry {
                    path: p,
                    len: meta.len(),
                    mtime: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                });
            }
        }
    }
    out
}

#[async_trait]
impl CasStore for DiskCasStore {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(true);
        }
        let path = self.blob_path("cas", &hash);
        match fs::metadata(&path) {
            Ok(meta) if meta.is_file() && meta.len() as i64 == digest.size_bytes => Ok(true),
            _ => Ok(false),
        }
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        validate_digest(digest)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(Some(Bytes::new()));
        }
        let path = self.blob_path("cas", &hash);
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if verify_bytes_match_digest(digest, &bytes).is_err() {
            warn!(hash = %hash, path = %path.display(), "evicting corrupted CAS blob from disk");
            let _ = fs::remove_file(&path);
            return Ok(None);
        }
        Self::touch_mtime(&path);
        Ok(Some(Bytes::from(bytes)))
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        verify_bytes_match_digest(digest, &data)?;
        let hash = digest.hash.to_ascii_lowercase();
        if digest.size_bytes == 0 && hash == EMPTY_SHA256 {
            return Ok(());
        }
        let path = self.blob_path("cas", &hash);
        if path.is_file() {
            Self::touch_mtime(&path);
            return Ok(());
        }
        let len = data.len() as u64;
        self.atomic_write_async(path, data).await?;
        self.maybe_schedule_eviction(len);
        Ok(())
    }

    async fn get_ac(&self, action_hash: &str) -> Result<Option<Bytes>> {
        let hash = Self::validate_hex64(action_hash)?;
        let path = self.blob_path("ac", &hash);
        match fs::read(&path) {
            Ok(b) => {
                Self::touch_mtime(&path);
                Ok(Some(Bytes::from(b)))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn put_ac(&self, action_hash: &str, data: Bytes) -> Result<()> {
        let hash = Self::validate_hex64(action_hash)?;
        let path = self.blob_path("ac", &hash);
        let len = data.len() as u64;
        self.atomic_write_async(path, data).await?;
        self.maybe_schedule_eviction(len);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RFD 0005: Tiered Cache Waterfall (`TieredCasStore`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CacheWritePolicy {
    /// Write synchronously to every writable tier (strict CI durability).
    All,
    /// Write synchronously to the first writable tier and replicate asynchronously to the rest.
    #[default]
    PrimaryPlusAsync,
    /// Write only to local disk tiers; remote tiers are read-only fallbacks.
    LocalOnly,
}

pub struct CacheTier {
    pub name: String,
    pub store: Arc<dyn CasStore>,
    pub read: bool,
    pub write: bool,
    pub is_local: bool,
    cooldown_until: RwLock<Option<Instant>>,
}

impl CacheTier {
    pub fn new(
        name: impl Into<String>,
        store: Arc<dyn CasStore>,
        read: bool,
        write: bool,
        is_local: bool,
    ) -> Self {
        Self {
            name: name.into(),
            store,
            read,
            write,
            is_local,
            cooldown_until: RwLock::new(None),
        }
    }

    async fn is_cooling_down(&self) -> bool {
        if self.is_local {
            return false;
        }
        let guard = self.cooldown_until.read().await;
        match *guard {
            Some(until) => Instant::now() < until,
            None => false,
        }
    }

    async fn mark_failed(&self, err: &anyhow::Error) {
        if self.is_local {
            return;
        }
        warn!(tier = %self.name, err = %err, "cache tier temporarily unreachable; entering 15s cooldown");
        *self.cooldown_until.write().await = Some(Instant::now() + Duration::from_secs(15));
    }

    async fn mark_ok(&self) {
        if self.is_local {
            return;
        }
        let mut guard = self.cooldown_until.write().await;
        if guard.is_some() {
            *guard = None;
        }
    }
}

/// Composes an ordered list of [`CasStore`] tiers (e.g. L1 local disk -> L2 LAN peer -> L3 R2).
///
/// - Reads cascade top-to-bottom; a hit at tier `k > 0` backfills earlier writable tiers.
/// - Remote failures trip a short circuit breaker and fall through seamlessly to the next tier.
/// - Writes obey [`CacheWritePolicy`].
pub struct TieredCasStore {
    tiers: Vec<Arc<CacheTier>>,
    write_policy: CacheWritePolicy,
}

impl TieredCasStore {
    pub fn new(tiers: Vec<Arc<CacheTier>>, write_policy: CacheWritePolicy) -> Self {
        Self {
            tiers,
            write_policy,
        }
    }

    pub fn tier_names(&self) -> Vec<&str> {
        self.tiers.iter().map(|t| t.name.as_str()).collect()
    }

    fn writable_tiers(&self) -> Vec<Arc<CacheTier>> {
        self.tiers
            .iter()
            .filter(|t| t.write && (self.write_policy != CacheWritePolicy::LocalOnly || t.is_local))
            .cloned()
            .collect()
    }
}

#[async_trait]
impl CasStore for TieredCasStore {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        validate_digest(digest)?;
        if digest.size_bytes == 0 && digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return Ok(true);
        }
        for tier in &self.tiers {
            if !tier.read || tier.is_cooling_down().await {
                continue;
            }
            match tier.store.contains_cas(digest).await {
                Ok(true) => {
                    tier.mark_ok().await;
                    return Ok(true);
                }
                Ok(false) => {
                    tier.mark_ok().await;
                }
                Err(err) => {
                    tier.mark_failed(&err).await;
                }
            }
        }
        Ok(false)
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        validate_digest(digest)?;
        if digest.size_bytes == 0 && digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return Ok(Some(Bytes::new()));
        }
        for (idx, tier) in self.tiers.iter().enumerate() {
            if !tier.read || tier.is_cooling_down().await {
                continue;
            }
            match tier.store.get_cas(digest).await {
                Ok(Some(bytes)) => {
                    verify_bytes_match_digest(digest, &bytes)?;
                    tier.mark_ok().await;
                    debug!(tier = %tier.name, hash = %digest.hash, "tiered CAS hit");
                    // Backfill earlier writable tiers (e.g. L3 -> L1 local disk).
                    for earlier in &self.tiers[..idx] {
                        if earlier.write
                            && (self.write_policy != CacheWritePolicy::LocalOnly
                                || earlier.is_local)
                            && !earlier.is_cooling_down().await
                        {
                            let t = Arc::clone(earlier);
                            let d = digest.clone();
                            let b = bytes.clone();
                            if t.is_local {
                                let _ = t.store.put_cas(&d, b).await;
                            } else {
                                tokio::spawn(async move {
                                    let _ = t.store.put_cas(&d, b).await;
                                });
                            }
                        }
                    }
                    return Ok(Some(bytes));
                }
                Ok(None) => {
                    tier.mark_ok().await;
                }
                Err(err) => {
                    tier.mark_failed(&err).await;
                }
            }
        }
        Ok(None)
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        verify_bytes_match_digest(digest, &data)?;
        if digest.size_bytes == 0 && digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return Ok(());
        }
        let targets = self.writable_tiers();
        if targets.is_empty() {
            return Ok(());
        }
        let mut any_ok = false;
        let mut last_err: Option<anyhow::Error> = None;

        for (i, tier) in targets.into_iter().enumerate() {
            if tier.is_cooling_down().await {
                continue;
            }
            let should_async =
                self.write_policy == CacheWritePolicy::PrimaryPlusAsync && i > 0 && any_ok;
            if should_async {
                let d = digest.clone();
                let b = data.clone();
                tokio::spawn(async move {
                    if let Err(err) = tier.store.put_cas(&d, b).await {
                        tier.mark_failed(&err).await;
                    } else {
                        tier.mark_ok().await;
                    }
                });
            } else {
                match tier.store.put_cas(digest, data.clone()).await {
                    Ok(()) => {
                        tier.mark_ok().await;
                        any_ok = true;
                    }
                    Err(err) => {
                        tier.mark_failed(&err).await;
                        last_err = Some(err);
                    }
                }
            }
        }

        if any_ok {
            Ok(())
        } else if let Some(err) = last_err {
            Err(err)
        } else {
            Ok(())
        }
    }

    async fn get_ac(&self, action_hash: &str) -> Result<Option<Bytes>> {
        for (idx, tier) in self.tiers.iter().enumerate() {
            if !tier.read || tier.is_cooling_down().await {
                continue;
            }
            match tier.store.get_ac(action_hash).await {
                Ok(Some(bytes)) => {
                    tier.mark_ok().await;
                    for earlier in &self.tiers[..idx] {
                        if earlier.write
                            && (self.write_policy != CacheWritePolicy::LocalOnly
                                || earlier.is_local)
                            && !earlier.is_cooling_down().await
                        {
                            let t = Arc::clone(earlier);
                            let h = action_hash.to_owned();
                            let b = bytes.clone();
                            if t.is_local {
                                let _ = t.store.put_ac(&h, b).await;
                            } else {
                                tokio::spawn(async move {
                                    let _ = t.store.put_ac(&h, b).await;
                                });
                            }
                        }
                    }
                    return Ok(Some(bytes));
                }
                Ok(None) => {
                    tier.mark_ok().await;
                }
                Err(err) => {
                    tier.mark_failed(&err).await;
                }
            }
        }
        Ok(None)
    }

    async fn put_ac(&self, action_hash: &str, data: Bytes) -> Result<()> {
        let targets = self.writable_tiers();
        if targets.is_empty() {
            return Ok(());
        }
        let mut any_ok = false;
        let mut last_err: Option<anyhow::Error> = None;

        for (i, tier) in targets.into_iter().enumerate() {
            if tier.is_cooling_down().await {
                continue;
            }
            let should_async =
                self.write_policy == CacheWritePolicy::PrimaryPlusAsync && i > 0 && any_ok;
            if should_async {
                let h = action_hash.to_owned();
                let b = data.clone();
                tokio::spawn(async move {
                    if let Err(err) = tier.store.put_ac(&h, b).await {
                        tier.mark_failed(&err).await;
                    } else {
                        tier.mark_ok().await;
                    }
                });
            } else {
                match tier.store.put_ac(action_hash, data.clone()).await {
                    Ok(()) => {
                        tier.mark_ok().await;
                        any_ok = true;
                    }
                    Err(err) => {
                        tier.mark_failed(&err).await;
                        last_err = Some(err);
                    }
                }
            }
        }

        if any_ok {
            Ok(())
        } else if let Some(err) = last_err {
            Err(err)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct AlwaysFailCas;

    #[async_trait]
    impl CasStore for AlwaysFailCas {
        async fn contains_cas(&self, _: &Digest) -> Result<bool> {
            bail!("offline LAN peer")
        }
        async fn get_cas(&self, _: &Digest) -> Result<Option<Bytes>> {
            bail!("offline LAN peer")
        }
        async fn put_cas(&self, _: &Digest, _: Bytes) -> Result<()> {
            bail!("offline LAN peer")
        }
        async fn get_ac(&self, _: &str) -> Result<Option<Bytes>> {
            bail!("offline LAN peer")
        }
        async fn put_ac(&self, _: &str, _: Bytes) -> Result<()> {
            bail!("offline LAN peer")
        }
    }

    #[tokio::test]
    async fn disk_cas_verifies_sha256_and_enforces_lru_quota() {
        let dir =
            std::env::temp_dir().join(format!("cloudbuild-diskcas-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let store = DiskCasStore::open(&dir, 30).unwrap();

        // Corrupt write is rejected before touching disk.
        let bad_digest = Digest {
            hash: "0".repeat(64),
            size_bytes: 5,
        };
        assert!(
            store
                .put_cas(&bad_digest, Bytes::from_static(b"hello"))
                .await
                .is_err()
        );

        // Put three 14-byte blobs against a 30-byte quota -> triggers LRU eviction.
        for payload in [b"blob-number-01", b"blob-number-02", b"blob-number-03"] {
            let d = digest_of(payload);
            store
                .put_cas(&d, Bytes::copy_from_slice(payload))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let stats = store.stats();
        assert!(
            stats.used_bytes <= 30,
            "expected used_bytes <= 30, got {}",
            stats.used_bytes
        );

        // Tampering a stored blob on disk is detected and evicted on read.
        let d3 = digest_of(b"blob-number-03");
        let p3 = store.blob_path("cas", &d3.hash);
        fs::write(&p3, b"corrupted-data").unwrap();
        assert!(store.get_cas(&d3).await.unwrap().is_none());
        assert!(!p3.exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn tiered_cas_cascades_skips_offline_l2_and_backfills_l1() {
        let l1 = Arc::new(MemoryCas::new());
        let l2_offline = Arc::new(AlwaysFailCas);
        let l3 = Arc::new(MemoryCas::new());

        let payload = Bytes::from_static(b"hello-from-r2-l3");
        let digest = digest_of(&payload);
        l3.put_cas(&digest, payload.clone()).await.unwrap();

        let tiered = TieredCasStore::new(
            vec![
                Arc::new(CacheTier::new("l1-disk", l1.clone(), true, true, true)),
                Arc::new(CacheTier::new(
                    "l2-linux_01",
                    l2_offline,
                    true,
                    true,
                    false,
                )),
                Arc::new(CacheTier::new("l3-r2", l3.clone(), true, true, false)),
            ],
            CacheWritePolicy::All,
        );

        // Read misses L1, skips offline L2, hits L3, AND backfills L1!
        let got = tiered.get_cas(&digest).await.unwrap().unwrap();
        assert_eq!(got, payload);
        assert!(l1.contains_cas(&digest).await.unwrap());
    }
}
