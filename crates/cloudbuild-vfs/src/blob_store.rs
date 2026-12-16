use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use cloudbuild_vfs_core::lru::{Durability, Evicted, EvictionPolicy, LruState};
use cloudbuild_vfs_core::singleflight::Singleflight;
use cloudbuild_vfs_core::sync::Mutex;
use walkdir::WalkDir;

use crate::manifest::{BlobEncoding, BlobHash, blob_path};

#[derive(Debug, Default)]
pub struct CacheStats {
    pub local_hits: AtomicU64,
    pub lan_hits: AtomicU64,
    pub lan_bytes: AtomicU64,
    pub remote_fetches: AtomicU64,
    pub remote_bytes: AtomicU64,
    pub evictions: AtomicU64,
    pub evicted_bytes: AtomicU64,
    pub uploads: AtomicU64,
    pub uploaded_bytes: AtomicU64,
}

impl CacheStats {
    pub fn snapshot(&self) -> CacheStatsSnapshot {
        CacheStatsSnapshot {
            local_hits: self.local_hits.load(Ordering::Relaxed),
            lan_hits: self.lan_hits.load(Ordering::Relaxed),
            lan_bytes: self.lan_bytes.load(Ordering::Relaxed),
            remote_fetches: self.remote_fetches.load(Ordering::Relaxed),
            remote_bytes: self.remote_bytes.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            evicted_bytes: self.evicted_bytes.load(Ordering::Relaxed),
            uploads: self.uploads.load(Ordering::Relaxed),
            uploaded_bytes: self.uploaded_bytes.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct CacheStatsSnapshot {
    pub local_hits: u64,
    pub lan_hits: u64,
    pub lan_bytes: u64,
    pub remote_fetches: u64,
    pub remote_bytes: u64,
    pub evictions: u64,
    pub evicted_bytes: u64,
    pub uploads: u64,
    pub uploaded_bytes: u64,
}

/// Where a file's bytes are: `size` bytes at `blob_offset` in a (possibly compressed) blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileInBlob {
    pub blob: BlobHash,
    pub encoding: BlobEncoding,
    pub blob_offset: u64,
    pub size: u64,
}

#[derive(Debug)]
pub struct BlobStore {
    cache_dir: PathBuf,
    max_bytes: u64,
    remote_url: Option<String>,
    lan_peers: Mutex<Vec<String>>,
    http: reqwest::Client,
    lru: Mutex<LruState>,
    inflight: Singleflight<BlobHash>,
    tmp_seq: AtomicU64,
    pub stats: CacheStats,
}

#[derive(Clone, Debug, Default)]
pub struct HttpAuth {
    pub bearer_token: Option<String>,
    pub access_jwt: Option<String>,
    pub cf_access_client_id: Option<String>,
    pub cf_access_client_secret: Option<String>,
}

impl BlobStore {
    pub fn new(
        cache_dir: PathBuf,
        max_bytes: u64,
        remote_url: Option<String>,
        auth: &HttpAuth,
    ) -> Result<Self> {
        fs::create_dir_all(&cache_dir)?;
        let mut lru = LruState::new();
        for entry in WalkDir::new(&cache_dir).min_depth(3).max_depth(3) {
            let Ok(entry) = entry else { continue };
            if !entry.file_type().is_file() {
                continue;
            }
            let Some(name) = entry.file_name().to_str() else {
                continue;
            };
            let Ok(hash) = BlobHash::from_hex(name) else {
                continue;
            };
            if let Ok(meta) = entry.metadata() {
                lru.insert(hash, meta.len(), Durability::InR2);
            }
        }
        let http = build_http_client(64, auth)?;
        Ok(Self {
            cache_dir,
            max_bytes,
            remote_url: remote_url.map(|u| u.trim_end_matches('/').to_owned()),
            lan_peers: Mutex::new(Vec::new()),
            http,
            lru: Mutex::new(lru),
            inflight: Singleflight::new(),
            tmp_seq: AtomicU64::new(1),
            stats: CacheStats::default(),
        })
    }

    /// Configure L2 LAN storage peer base URLs (e.g. `http://10.0.0.11:9876`) checked
    /// before falling back over WAN to Cloudflare R2.
    pub fn set_lan_peers(&self, peers: Vec<String>) {
        let normalized: Vec<String> = peers
            .into_iter()
            .map(|p| p.trim_end_matches('/').to_owned())
            .filter(|p| !p.is_empty())
            .collect();
        *self.lan_peers.lock() = normalized;
    }

    pub fn local_bytes(&self) -> u64 {
        self.lru.lock().total_bytes()
    }

    pub fn local_blob_count(&self) -> usize {
        self.lru.lock().len()
    }

    pub fn path_for(&self, hash: &BlobHash) -> PathBuf {
        blob_path(&self.cache_dir, hash)
    }

    pub async fn ensure_local(&self, hash: BlobHash, encoding: BlobEncoding) -> Result<PathBuf> {
        let local_path = self.path_for(&hash);
        if self.lru.lock().touch(&hash) && local_path.exists() {
            self.stats.local_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(local_path);
        }

        // Singleflight per blob/pack hash so concurrent NFS reads don't stampede remote.
        let _guard = self.inflight.lock(hash).await;

        if self.lru.lock().touch(&hash) && local_path.exists() {
            self.stats.local_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(local_path);
        }

        // L2 Tier: check reachable LAN storage peers before falling back over WAN to R2.
        let peers_snapshot = self.lan_peers.lock().clone();
        let hex = hash.to_hex();
        let mut fetched = None;
        for peer in &peers_snapshot {
            let lan_url = format!("{peer}/cas/{hex}");
            if let Ok(resp) = self
                .http
                .get(&lan_url)
                .timeout(std::time::Duration::from_millis(750))
                .send()
                .await
                && resp.status().is_success()
                && let Ok(b) = resp.bytes().await
                && blake3::hash(&b).as_bytes() == &hash.0
            {
                self.stats.lan_hits.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .lan_bytes
                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                fetched = Some(b);
                break;
            }
        }

        let mut last_err = None;
        let url_for_err = if fetched.is_none() {
            let Some(remote) = &self.remote_url else {
                bail!("blob {:?} missing locally and no remote configured", hash);
            };
            let url = format!("{remote}/b/{hex}");
            for attempt in 0..3 {
                match self.http.get(&url).send().await {
                    Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                        Ok(b) => {
                            fetched = Some(b);
                            break;
                        }
                        Err(e) => last_err = Some(anyhow::Error::from(e)),
                    },
                    Ok(resp) => {
                        last_err = Some(anyhow::anyhow!("GET {url} returned {}", resp.status()));
                    }
                    Err(e) => {
                        last_err = Some(anyhow::Error::from(e));
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50 * (attempt + 1))).await;
            }
            url
        } else {
            String::new()
        };
        let wire_bytes = match fetched {
            Some(b) => b,
            None => {
                let cause = last_err.unwrap_or_else(|| anyhow::anyhow!("no attempt was made"));
                return Err(cause).with_context(|| format!("GET {url_for_err}"));
            }
        };

        // Always verify blake3(wire_bytes) == hash BEFORE feeding bytes to zstd decoder
        // (enforces specs/content-integrity.spock).
        let actual = blake3::hash(&wire_bytes);
        if actual.as_bytes() != &hash.0 {
            bail!(
                "corrupt blob from remote: expected {:?}, got {}",
                hash,
                actual.to_hex()
            );
        }

        let wire_size = wire_bytes.len() as u64;
        let local_bytes: Vec<u8> = match encoding {
            BlobEncoding::Raw => wire_bytes.to_vec(),
            BlobEncoding::Zstd => {
                tokio::task::spawn_blocking(move || {
                    zstd::stream::decode_all(&wire_bytes[..]).context("zstd decode blob")
                })
                .await??
            }
        };
        let local_size = local_bytes.len() as u64;
        self.write_local_blob(&local_path, &local_bytes).await?;

        self.stats.remote_fetches.fetch_add(1, Ordering::Relaxed);
        self.stats
            .remote_bytes
            .fetch_add(wire_size, Ordering::Relaxed);

        let to_remove = {
            let mut lru = self.lru.lock();
            lru.insert(hash, local_size, Durability::InR2);
            lru.evict_over(self.max_bytes, Some(hash), self.eviction_policy())
        };
        drop(_guard);
        self.remove_evicted(to_remove).await;

        Ok(local_path)
    }

    /// Which blobs eviction may remove: with a remote, only those it can refetch.
    fn eviction_policy(&self) -> EvictionPolicy {
        if self.remote_url.is_some() {
            EvictionPolicy::DurableOnly
        } else {
            EvictionPolicy::Any
        }
    }

    /// Reads up to `count` bytes at `offset` within `file`, pinning its blob in the local LRU
    /// while the read is in flight (enforcing `specs/lru-eviction-safety.spock`).
    pub async fn read_slice(&self, file: FileInBlob, offset: u64, count: u32) -> Result<Vec<u8>> {
        if offset >= file.size {
            return Ok(Vec::new());
        }
        let blob_hash = file.blob;
        let path = self.ensure_local_pinned(blob_hash, file.encoding).await?;
        struct UnpinGuard<'a> {
            lru: &'a Mutex<LruState>,
            hash: BlobHash,
        }
        impl Drop for UnpinGuard<'_> {
            fn drop(&mut self) {
                self.lru.lock().unpin(self.hash);
            }
        }
        let _guard = UnpinGuard {
            lru: &self.lru,
            hash: blob_hash,
        };
        let to_read = (file.size - offset).min(u64::from(count)) as usize;
        let abs_offset = file.blob_offset + offset;
        tokio::task::spawn_blocking(move || read_exact_slice(&path, abs_offset, to_read)).await?
    }

    async fn ensure_local_pinned(&self, hash: BlobHash, encoding: BlobEncoding) -> Result<PathBuf> {
        let local_path = self.path_for(&hash);
        {
            let mut lru = self.lru.lock();
            if lru.touch(&hash) && local_path.exists() {
                lru.pin(hash);
                self.stats.local_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(local_path);
            }
        }
        loop {
            let path = self.ensure_local(hash, encoding).await?;
            let mut lru = self.lru.lock();
            if lru.touch(&hash) && path.exists() {
                lru.pin(hash);
                return Ok(path);
            }
        }
    }

    pub async fn store_bytes(self: &Arc<Self>, bytes: Vec<u8>) -> Result<BlobHash> {
        let hash = BlobHash(*blake3::hash(&bytes).as_bytes());
        let size = bytes.len() as u64;
        let local_path = self.path_for(&hash);
        let to_remove = {
            let _guard = self.inflight.lock(hash).await;
            let already_valid = fs::metadata(&local_path)
                .map(|m| m.is_file() && m.len() == size)
                .unwrap_or(false);
            if !already_valid {
                self.write_local_blob(&local_path, &bytes).await?;
            }
            // Until it is uploaded, a blob written here exists only here (when there is a remote).
            let durability = match self.eviction_policy() {
                EvictionPolicy::DurableOnly => Durability::LocalOnly,
                EvictionPolicy::Any => Durability::InR2,
            };
            let mut lru = self.lru.lock();
            lru.insert(hash, size, durability);
            lru.evict_over(self.max_bytes, Some(hash), self.eviction_policy())
        };
        self.remove_evicted(to_remove).await;

        if let Some(remote) = self.remote_url.clone() {
            let this = self.clone();
            tokio::spawn(async move {
                let url = format!("{remote}/b/{}", hash.to_hex());
                if let Ok(resp) = this.http.put(&url).body(bytes).send().await
                    && resp.status().is_success()
                {
                    this.stats.uploads.fetch_add(1, Ordering::Relaxed);
                    this.stats.uploaded_bytes.fetch_add(size, Ordering::Relaxed);
                    let to_remove = {
                        let mut lru = this.lru.lock();
                        lru.mark_confirmed_in_r2(hash);
                        lru.evict_over(this.max_bytes, None, EvictionPolicy::DurableOnly)
                    };
                    this.remove_evicted(to_remove).await;
                }
            });
        }
        Ok(hash)
    }

    async fn remove_evicted(&self, evicted: Vec<Evicted>) {
        for ev in evicted {
            let _guard = self.inflight.lock(ev.hash).await;
            // If another task re-inserted this blob into the LRU after eviction released the lock,
            // leave its file intact so live/pinned or LocalOnly blobs are never unlinked.
            if self.lru.lock().contains(&ev.hash) {
                continue;
            }
            let p = self.path_for(&ev.hash);
            let _ = tokio::fs::remove_file(&p).await;
            self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            self.stats
                .evicted_bytes
                .fetch_add(ev.size, Ordering::Relaxed);
        }
    }

    async fn write_local_blob(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        if let Some(p) = path.parent() {
            tokio::fs::create_dir_all(p).await?;
        }
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = path.with_extension(format!("tmp.{}.{seq}", std::process::id()));
        if let Err(err) = tokio::fs::write(&tmp, bytes).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(err.into());
        }
        if let Err(err) = tokio::fs::rename(&tmp, path).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(err.into());
        }
        Ok(())
    }
}

pub fn build_http_client(pool_max_idle: usize, auth: &HttpAuth) -> Result<reqwest::Client> {
    let mut headers = reqwest::header::HeaderMap::new();
    let cf_id = auth
        .cf_access_client_id
        .clone()
        .or_else(|| std::env::var("CF_ACCESS_CLIENT_ID").ok());
    let cf_secret = auth
        .cf_access_client_secret
        .clone()
        .or_else(|| std::env::var("CF_ACCESS_CLIENT_SECRET").ok());
    if let (Some(id), Some(secret)) = (cf_id, cf_secret)
        && !id.is_empty()
        && !secret.is_empty()
    {
        headers.insert(
            "CF-Access-Client-Id",
            reqwest::header::HeaderValue::from_str(&id)?,
        );
        headers.insert(
            "CF-Access-Client-Secret",
            reqwest::header::HeaderValue::from_str(&secret)?,
        );
    }
    if let Some(jwt) = &auth.access_jwt {
        headers.insert(
            "cf-access-jwt-assertion",
            reqwest::header::HeaderValue::from_str(jwt)?,
        );
    }
    if let Some(token) = &auth.bearer_token {
        headers.insert(
            reqwest::header::AUTHORIZATION,
            reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))?,
        );
    }
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .pool_max_idle_per_host(pool_max_idle)
        .tcp_nodelay(true)
        .build()?)
}

pub fn read_exact_slice(path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, offset)?;
    Ok(buf)
}

pub fn read_file_range(path: &Path, offset: u64, count: u32) -> Result<Vec<u8>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let len = file.metadata()?.len();
    if offset >= len {
        return Ok(Vec::new());
    }
    let to_read = (len - offset).min(count as u64) as usize;
    let mut buf = vec![0u8; to_read];
    file.read_exact_at(&mut buf, offset)?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_store_bytes_same_hash_never_fails_or_corrupts() {
        let dir = tempfile::Builder::new()
            .prefix("cloudbuild-blobstore-race-")
            .tempdir()
            .unwrap();
        let store = Arc::new(
            BlobStore::new(
                dir.path().join("blobs"),
                32 * 1024 * 1024,
                None,
                &HttpAuth::default(),
            )
            .unwrap(),
        );

        for round in 0..20u8 {
            let payload = vec![round.wrapping_add(1); 64 * 1024];
            let expected_hash = BlobHash(*blake3::hash(&payload).as_bytes());
            let mut tasks = Vec::new();
            for _ in 0..16 {
                let s = store.clone();
                let data = payload.clone();
                tasks.push(tokio::spawn(async move { s.store_bytes(data).await }));
            }
            for t in tasks {
                let got_hash = t
                    .await
                    .unwrap()
                    .expect("concurrent store_bytes for identical hash must succeed");
                assert_eq!(got_hash, expected_hash);
            }
            let got = store
                .read_slice(
                    FileInBlob {
                        blob: expected_hash,
                        encoding: BlobEncoding::Raw,
                        blob_offset: 0,
                        size: payload.len() as u64,
                    },
                    0,
                    payload.len() as u32,
                )
                .await
                .expect("stored blob must be readable");
            assert_eq!(
                got, payload,
                "round {round}: stored blob must not be truncated"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_eviction_and_restore_never_unlinks_live_blob() {
        let dir = tempfile::Builder::new()
            .prefix("cloudbuild-blobstore-evict-")
            .tempdir()
            .unwrap();
        let store = Arc::new(
            BlobStore::new(
                dir.path().join("blobs"),
                96 * 1024,
                None,
                &HttpAuth::default(),
            )
            .unwrap(),
        );

        let payload_a = vec![b'A'; 64 * 1024];
        let payload_b = vec![b'B'; 64 * 1024];
        let hash_a = store.store_bytes(payload_a.clone()).await.unwrap();

        for round in 0..32 {
            let s1 = store.clone();
            let s2 = store.clone();
            let b = payload_b.clone();
            let a = payload_a.clone();
            let h1 = tokio::spawn(async move { s1.store_bytes(b).await });
            let h2 = tokio::spawn(async move { s2.store_bytes(a).await });
            h1.await.unwrap().expect("store B must succeed");
            h2.await.unwrap().expect("store A must succeed");

            // Ensure A is present in LRU; if B happened to finish after A, re-store A.
            store.store_bytes(payload_a.clone()).await.unwrap();
            let got = store
                .read_slice(
                    FileInBlob {
                        blob: hash_a,
                        encoding: BlobEncoding::Raw,
                        blob_offset: 0,
                        size: payload_a.len() as u64,
                    },
                    0,
                    payload_a.len() as u32,
                )
                .await
                .unwrap_or_else(|e| panic!("round {round}: live blob A failed read_slice: {e}"));
            assert_eq!(got, payload_a);
        }
    }
}
