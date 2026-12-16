//! Content-Addressable Storage (CAS) and Action Cache (AC) backed by CloudBuild's
//! Cloudflare R2 HTTP Remote Cache (`/cas/{sha256}` and `/ac/{sha256}`).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use http::{HeaderName, HeaderValue, Method, StatusCode};
use sha2::{Digest as Sha2Digest, Sha256};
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

    /// Check whether `digest` is already present in fast local storage (without consulting
    /// remote/upstream tiers). Used by `ByteStream.Write` so an explicit Bazel upload is never
    /// short-circuited based solely on remote presence when the blob is missing locally.
    async fn contains_cas_local(&self, digest: &Digest) -> Result<bool> {
        self.contains_cas(digest).await
    }

    /// Evict any cached presence / inline metadata for `digest` (e.g. after a `MISSING` miss)
    /// so subsequent `FindMissingBlobs` queries re-check live storage and accept re-uploads.
    async fn invalidate_cas(&self, _digest: &Digest) {}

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

    fn remove_hash(&mut self, hash: &str) {
        self.known_present.remove(hash);
        if let Some(removed) = self.blobs.remove(hash) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.len());
        }
    }
}

/// HTTP/HTTPS CAS + Action Cache client talking to CloudBuild's `/cas/{sha256}` & `/ac/{sha256}`.
///
/// Uses a pooled HTTP/2 + keep-alive `reqwest::Client` (with OS native TLS roots) and a bounded
/// concurrency semaphore so bursty Bazel `FindMissingBlobs` / `get_cas` calls multiplex over
/// persistent connections instead of opening hundreds of parallel TCP+TLS handshakes.
pub struct HttpR2Cas {
    cfg: HttpR2CasConfig,
    client: reqwest::Client,
    sem: Arc<tokio::sync::Semaphore>,
    cache: Arc<RwLock<LocalBlobCache>>,
}

impl HttpR2Cas {
    pub fn new(cfg: HttpR2CasConfig) -> Self {
        let connect_timeout = Duration::from_millis(cfg.connect_timeout_ms.unwrap_or(5_000));
        let client = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .pool_max_idle_per_host(16)
            .pool_idle_timeout(Duration::from_secs(60))
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .expect("build reqwest CAS client");
        Self {
            cfg,
            client,
            sem: Arc::new(tokio::sync::Semaphore::new(24)),
            cache: Arc::new(RwLock::new(LocalBlobCache::new())),
        }
    }

    async fn send_once(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
    ) -> Result<(StatusCode, Bytes)> {
        let _permit = self
            .sem
            .acquire()
            .await
            .map_err(|_| anyhow!("CAS semaphore closed"))?;
        let base = self.cfg.base_url.trim_end_matches('/');
        let full_url = format!("{base}{path}");
        let is_head = method == Method::HEAD;
        let request_timeout = if is_head {
            Duration::from_secs(6)
        } else {
            Duration::from_secs(25)
        };

        let mut req_builder = self
            .client
            .request(method, &full_url)
            .timeout(request_timeout);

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

        if !body.is_empty() {
            req_builder = req_builder.body(body);
        }

        let resp = req_builder
            .send()
            .await
            .with_context(|| format!("CAS request to {full_url} failed"))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .with_context(|| format!("reading CAS response body from {full_url}"))?;
        Ok((status, bytes))
    }

    async fn send(&self, method: Method, path: &str, body: Bytes) -> Result<(StatusCode, Bytes)> {
        const BACKOFF_MS: [u64; 2] = [120, 350];
        let mut last_res = None;
        for (attempt, delay_ms) in BACKOFF_MS
            .iter()
            .copied()
            .map(Some)
            .chain(std::iter::once(None))
            .enumerate()
        {
            match self.send_once(method.clone(), path, body.clone()).await {
                Ok((status, bytes))
                    if matches!(
                        status,
                        StatusCode::TOO_MANY_REQUESTS
                            | StatusCode::BAD_GATEWAY
                            | StatusCode::SERVICE_UNAVAILABLE
                            | StatusCode::GATEWAY_TIMEOUT
                    ) =>
                {
                    if let Some(ms) = delay_ms {
                        debug!(
                            method = %method,
                            path = %path,
                            status = %status,
                            attempt = attempt + 1,
                            "retrying transient HTTP CAS status"
                        );
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        last_res = Some(Ok((status, bytes)));
                    } else {
                        return Ok((status, bytes));
                    }
                }
                Ok(ok) => return Ok(ok),
                Err(err) => {
                    if let Some(ms) = delay_ms {
                        debug!(
                            method = %method,
                            path = %path,
                            err = %err,
                            attempt = attempt + 1,
                            "retrying transient HTTP CAS transport error"
                        );
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                        last_res = Some(Err(err));
                    } else {
                        return Err(err);
                    }
                }
            }
        }
        last_res.unwrap_or_else(|| bail!("CAS request {method} {path} exhausted retries"))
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
            self.cache.write().await.remove_hash(&hash);
            return Ok(None);
        }
        if !status.is_success() {
            bail!("CAS GET /cas/{hash} returned HTTP {status}");
        }
        verify_bytes_match_digest(digest, &body)?;
        self.cache.write().await.insert_blob(hash, body.clone());
        Ok(Some(body))
    }

    async fn invalidate_cas(&self, digest: &Digest) {
        let hash = digest.hash.to_ascii_lowercase();
        self.cache.write().await.remove_hash(&hash);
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
    // Sort oldest mtime first (LRU). For production caches (>= 16 MiB), skip blobs touched
    // within the last 120s so in-flight RBE actions never lose their Action/Command/input blobs.
    entries.sort_by_key(|e| e.mtime);
    let now = SystemTime::now();
    let protect_window = if max_bytes >= 16 * 1024 * 1024 {
        Duration::from_secs(120)
    } else {
        Duration::ZERO
    };
    let target = (max_bytes * 9) / 10;
    let mut evicted_bytes = 0u64;
    for entry in entries {
        if total <= target {
            break;
        }
        if !protect_window.is_zero()
            && let Ok(age) = now.duration_since(entry.mtime)
            && age < protect_window
        {
            continue;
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
            let existing_valid = fs::read(&path)
                .ok()
                .is_some_and(|b| verify_bytes_match_digest(digest, &b).is_ok());
            if existing_valid {
                Self::touch_mtime(&path);
                return Ok(());
            }
            warn!(hash = %hash, path = %path.display(), "overwriting corrupted CAS blob on disk");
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

const TIER_FAILURE_THRESHOLD: u32 = 5;
const TIER_COOLDOWN_SECS: u64 = 5;
const MAX_ASYNC_REPLICATION_INFLIGHT: usize = 12;

pub struct CacheTier {
    pub name: String,
    pub store: Arc<dyn CasStore>,
    pub read: bool,
    pub write: bool,
    pub is_local: bool,
    consecutive_failures: AtomicU32,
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
            consecutive_failures: AtomicU32::new(0),
            cooldown_until: RwLock::new(None),
        }
    }

    pub async fn is_cooling_down(&self) -> bool {
        if self.is_local {
            return false;
        }
        let guard = self.cooldown_until.read().await;
        match *guard {
            Some(until) => Instant::now() < until,
            None => false,
        }
    }

    pub async fn clear_cooldown(&self) {
        if self.is_local {
            return;
        }
        *self.cooldown_until.write().await = None;
    }

    pub fn failure_streak(&self) -> u32 {
        self.consecutive_failures.load(Ordering::Acquire)
    }

    async fn mark_failed(&self, err: &anyhow::Error) {
        if self.is_local {
            return;
        }
        let streak = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
        if streak >= TIER_FAILURE_THRESHOLD {
            warn!(
                tier = %self.name,
                streak,
                cooldown_secs = TIER_COOLDOWN_SECS,
                err = %err,
                "cache tier repeatedly unreachable; entering short cooldown"
            );
            *self.cooldown_until.write().await =
                Some(Instant::now() + Duration::from_secs(TIER_COOLDOWN_SECS));
            self.consecutive_failures.store(0, Ordering::Release);
        } else {
            debug!(
                tier = %self.name,
                streak,
                err = %err,
                "transient cache tier error (below cooldown threshold)"
            );
        }
    }

    async fn mark_ok(&self) {
        if self.is_local {
            return;
        }
        self.consecutive_failures.store(0, Ordering::Release);
        let mut guard = self.cooldown_until.write().await;
        if guard.is_some() {
            *guard = None;
        }
    }
}

/// Composes an ordered list of [`CasStore`] tiers (e.g. L1 local disk -> L2 LAN peer -> L3 R2).
///
/// - Reads cascade top-to-bottom; a hit at tier `k > 0` backfills earlier writable tiers.
/// - Repeated remote failures trip a short circuit breaker, and reads return `Err` rather than
///   falsely reporting `Ok(None)` when an authoritative remote tier could not be reached.
/// - Writes obey [`CacheWritePolicy`] with bounded background async replication concurrency.
pub struct TieredCasStore {
    tiers: Vec<Arc<CacheTier>>,
    write_policy: CacheWritePolicy,
    async_rep_sem: Arc<tokio::sync::Semaphore>,
}

impl TieredCasStore {
    pub fn new(tiers: Vec<Arc<CacheTier>>, write_policy: CacheWritePolicy) -> Self {
        Self {
            tiers,
            write_policy,
            async_rep_sem: Arc::new(tokio::sync::Semaphore::new(MAX_ASYNC_REPLICATION_INFLIGHT)),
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
        let mut last_remote_err: Option<anyhow::Error> = None;
        for tier in &self.tiers {
            if !tier.read {
                continue;
            }
            if tier.is_cooling_down().await {
                if !tier.is_local {
                    last_remote_err = Some(anyhow!("tier {} in cooldown", tier.name));
                }
                continue;
            }
            match tier.store.contains_cas(digest).await {
                Ok(true) => {
                    tier.mark_ok().await;
                    return Ok(true);
                }
                Ok(false) => {
                    tier.mark_ok().await;
                    if !tier.is_local {
                        // A later authoritative remote tier answered cleanly, superseding any
                        // earlier optional peer outage/cooldown.
                        last_remote_err = None;
                    }
                }
                Err(err) => {
                    tier.mark_failed(&err).await;
                    if !tier.is_local {
                        last_remote_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = last_remote_err {
            return Err(err);
        }
        Ok(false)
    }

    async fn contains_cas_local(&self, digest: &Digest) -> Result<bool> {
        validate_digest(digest)?;
        if digest.size_bytes == 0 && digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return Ok(true);
        }
        let mut has_local = false;
        for tier in &self.tiers {
            if !tier.read || !tier.is_local {
                continue;
            }
            has_local = true;
            if tier.store.contains_cas(digest).await? {
                return Ok(true);
            }
        }
        if !has_local {
            return self.contains_cas(digest).await;
        }
        Ok(false)
    }

    async fn invalidate_cas(&self, digest: &Digest) {
        for tier in &self.tiers {
            tier.store.invalidate_cas(digest).await;
        }
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        validate_digest(digest)?;
        if digest.size_bytes == 0 && digest.hash.eq_ignore_ascii_case(EMPTY_SHA256) {
            return Ok(Some(Bytes::new()));
        }
        let mut last_remote_err: Option<anyhow::Error> = None;
        for (idx, tier) in self.tiers.iter().enumerate() {
            if !tier.read {
                continue;
            }
            if tier.is_cooling_down().await {
                if !tier.is_local {
                    last_remote_err = Some(anyhow!("tier {} in cooldown", tier.name));
                }
                continue;
            }
            match tier.store.get_cas(digest).await {
                Ok(Some(bytes)) => {
                    if let Err(err) = verify_bytes_match_digest(digest, &bytes) {
                        warn!(
                            tier = %tier.name,
                            hash = %digest.hash,
                            err = %err,
                            "cache tier returned corrupted CAS blob; continuing waterfall"
                        );
                        tier.store.invalidate_cas(digest).await;
                        tier.mark_failed(&err).await;
                        if !tier.is_local {
                            last_remote_err = Some(err);
                        }
                        continue;
                    }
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
                                let sem = Arc::clone(&self.async_rep_sem);
                                tokio::spawn(async move {
                                    let Ok(_permit) = sem.acquire_owned().await else {
                                        return;
                                    };
                                    let _ = t.store.put_cas(&d, b).await;
                                });
                            }
                        }
                    }
                    return Ok(Some(bytes));
                }
                Ok(None) => {
                    tier.mark_ok().await;
                    if !tier.is_local {
                        // A later authoritative remote tier answered cleanly, superseding any
                        // earlier optional peer outage/cooldown.
                        last_remote_err = None;
                    }
                }
                Err(err) => {
                    tier.mark_failed(&err).await;
                    if !tier.is_local {
                        last_remote_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = last_remote_err {
            return Err(err);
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
        let mut cooldown_err: Option<anyhow::Error> = None;

        for (i, tier) in targets.into_iter().enumerate() {
            if tier.is_cooling_down().await {
                cooldown_err = Some(anyhow!("tier {} in cooldown", tier.name));
                continue;
            }
            let should_async =
                self.write_policy == CacheWritePolicy::PrimaryPlusAsync && i > 0 && any_ok;
            if should_async {
                let d = digest.clone();
                let b = data.clone();
                let sem = Arc::clone(&self.async_rep_sem);
                tokio::spawn(async move {
                    let Ok(_permit) = sem.acquire_owned().await else {
                        return;
                    };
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

        if self.write_policy == CacheWritePolicy::All {
            if let Some(err) = last_err.or(cooldown_err) {
                return Err(err);
            }
            return Ok(());
        }

        if any_ok {
            Ok(())
        } else if let Some(err) = last_err.or(cooldown_err) {
            Err(err)
        } else {
            bail!("no writable cache tier accepted put_cas")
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
                                let sem = Arc::clone(&self.async_rep_sem);
                                tokio::spawn(async move {
                                    let Ok(_permit) = sem.acquire_owned().await else {
                                        return;
                                    };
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
        let mut cooldown_err: Option<anyhow::Error> = None;

        for (i, tier) in targets.into_iter().enumerate() {
            if tier.is_cooling_down().await {
                cooldown_err = Some(anyhow!("tier {} in cooldown", tier.name));
                continue;
            }
            let should_async =
                self.write_policy == CacheWritePolicy::PrimaryPlusAsync && i > 0 && any_ok;
            if should_async {
                let h = action_hash.to_owned();
                let b = data.clone();
                let sem = Arc::clone(&self.async_rep_sem);
                tokio::spawn(async move {
                    let Ok(_permit) = sem.acquire_owned().await else {
                        return;
                    };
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

        if self.write_policy == CacheWritePolicy::All {
            if let Some(err) = last_err.or(cooldown_err) {
                return Err(err);
            }
            return Ok(());
        }

        if any_ok {
            Ok(())
        } else if let Some(err) = last_err.or(cooldown_err) {
            Err(err)
        } else {
            bail!("no writable cache tier accepted put_ac")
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
                Arc::new(CacheTier::new("l2-linux_01", l2_offline, true, true, false)),
                Arc::new(CacheTier::new("l3-r2", l3.clone(), true, true, false)),
            ],
            CacheWritePolicy::All,
        );

        // Read misses L1, skips offline L2, hits L3, AND backfills L1!
        let got = tiered.get_cas(&digest).await.unwrap().unwrap();
        assert_eq!(got, payload);
        assert!(l1.contains_cas(&digest).await.unwrap());
    }

    #[tokio::test]
    async fn tiered_cas_returns_err_when_upstream_fails_and_separates_local_presence() {
        let l1 = Arc::new(MemoryCas::new());
        let l2_remote = Arc::new(MemoryCas::new());
        let payload = Bytes::from_static(b"remote-only-action-blob");
        let digest = digest_of(&payload);
        l2_remote.put_cas(&digest, payload.clone()).await.unwrap();

        // 1. Blob present in remote only -> contains_cas == true, contains_cas_local == false.
        let healthy = TieredCasStore::new(
            vec![
                Arc::new(CacheTier::new("l1", l1.clone(), true, true, true)),
                Arc::new(CacheTier::new("l2", l2_remote.clone(), true, true, false)),
            ],
            CacheWritePolicy::PrimaryPlusAsync,
        );
        assert!(healthy.contains_cas(&digest).await.unwrap());
        assert!(!healthy.contains_cas_local(&digest).await.unwrap());

        // 2. When remote fails on miss in L1, get_cas & contains_cas MUST return Err (never Ok(None)).
        let failing = TieredCasStore::new(
            vec![
                Arc::new(CacheTier::new("l1", l1.clone(), true, true, true)),
                Arc::new(CacheTier::new(
                    "l2",
                    Arc::new(AlwaysFailCas),
                    true,
                    true,
                    false,
                )),
            ],
            CacheWritePolicy::PrimaryPlusAsync,
        );
        assert!(failing.get_cas(&digest).await.is_err());
        assert!(failing.contains_cas(&digest).await.is_err());

        // 3. Single transient failure does NOT enter cooldown (requires TIER_FAILURE_THRESHOLD).
        let tier = Arc::new(CacheTier::new(
            "upstream",
            Arc::new(AlwaysFailCas),
            true,
            true,
            false,
        ));
        for _ in 0..(TIER_FAILURE_THRESHOLD - 1) {
            tier.mark_failed(&anyhow!("transient 502")).await;
            assert!(!tier.is_cooling_down().await);
        }
        tier.mark_failed(&anyhow!("5th consecutive 502")).await;
        assert!(tier.is_cooling_down().await);
    }

    #[tokio::test]
    async fn tiered_cas_offline_l2_does_not_poison_authoritative_l3_miss() {
        let l1 = Arc::new(MemoryCas::new());
        let l2_offline = Arc::new(AlwaysFailCas);
        let l3 = Arc::new(MemoryCas::new());

        let tiered = TieredCasStore::new(
            vec![
                Arc::new(CacheTier::new("l1-disk", l1, true, true, true)),
                Arc::new(CacheTier::new("l2-lan", l2_offline, true, true, false)),
                Arc::new(CacheTier::new("l3-r2", l3, true, true, false)),
            ],
            CacheWritePolicy::PrimaryPlusAsync,
        );

        let missing = digest_of(b"brand-new-bazel-input-not-in-any-tier");
        assert!(
            !tiered
                .contains_cas(&missing)
                .await
                .expect("offline L2 peer must not poison an authoritative L3 miss"),
        );
        assert!(
            tiered
                .get_cas(&missing)
                .await
                .expect("offline L2 peer must not poison an authoritative L3 get_cas miss")
                .is_none(),
        );
    }

    #[tokio::test]
    async fn tiered_cas_write_policy_all_and_cooldown_never_silently_drop_writes() {
        let l1 = Arc::new(MemoryCas::new());
        let l2_offline = Arc::new(AlwaysFailCas);
        let l3 = Arc::new(MemoryCas::new());

        // 1. CacheWritePolicy::All must fail if any writable tier fails (strict CI durability).
        let strict = TieredCasStore::new(
            vec![
                Arc::new(CacheTier::new("l1-disk", l1.clone(), true, true, true)),
                Arc::new(CacheTier::new(
                    "l2-lan",
                    l2_offline.clone(),
                    true,
                    true,
                    false,
                )),
                Arc::new(CacheTier::new("l3-r2", l3.clone(), true, true, false)),
            ],
            CacheWritePolicy::All,
        );
        let payload = Bytes::from_static(b"ci-durable-artifact");
        let digest = digest_of(&payload);
        assert!(
            strict.put_cas(&digest, payload.clone()).await.is_err(),
            "CacheWritePolicy::All must return Err when a writable tier fails"
        );
        assert!(
            strict
                .put_ac(&digest.hash, Bytes::from_static(b"ac-entry"))
                .await
                .is_err(),
            "CacheWritePolicy::All put_ac must return Err when a writable tier fails"
        );

        // 2. When all writable tiers enter cooldown, put_cas & put_ac must still return Err
        //    rather than silently returning Ok(()) without storing the blob anywhere.
        let remote_tier = Arc::new(CacheTier::new("l2-only", l2_offline, true, true, false));
        let remote_only =
            TieredCasStore::new(vec![remote_tier], CacheWritePolicy::PrimaryPlusAsync);
        for _ in 0..TIER_FAILURE_THRESHOLD {
            let _ = remote_only.put_cas(&digest, payload.clone()).await;
        }
        assert!(
            remote_only.put_cas(&digest, payload.clone()).await.is_err(),
            "put_cas must fail when all writable tiers are in cooldown"
        );
        assert!(
            remote_only
                .put_ac(&digest.hash, Bytes::from_static(b"ac-entry"))
                .await
                .is_err(),
            "put_ac must fail when all writable tiers are in cooldown"
        );
    }
}
