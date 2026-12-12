//! Content-Addressable Storage (CAS) and Action Cache (AC) backed by CloudBuild's
//! Cloudflare R2 HTTP Remote Cache (`/cas/{sha256}` and `/ac/{sha256}`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use http::{HeaderName, HeaderValue, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use sha2::{Digest as Sha2Digest, Sha256};
use tokio::net::TcpStream;
use tokio::sync::RwLock;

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
            .buffer_unordered(16)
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

/// Configuration for [`HttpR2Cas`] pointing at a deployed `cloudbuild-worker` or `cloudbuild serve`.
#[derive(Debug, Clone)]
pub struct HttpR2CasConfig {
    pub base_url: String,
    pub bearer_token: Option<String>,
    pub cf_access_client_id: Option<String>,
    pub cf_access_client_secret: Option<String>,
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

        let req = req_builder.body(Full::new(body))?;
        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect to {host}:{port}"))?;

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
