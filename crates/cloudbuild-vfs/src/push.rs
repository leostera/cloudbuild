use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::blob_store::{HttpAuth, build_http_client};
use crate::manifest::{BlobHash, EntryKind, Manifest, blob_path};

const MULTIPART_THRESHOLD: u64 = 32 * 1024 * 1024;
const PART_SIZE: usize = 32 * 1024 * 1024;
/// A small blob's upload is tried this many times before the push fails.
const UPLOAD_ATTEMPTS: u32 = 3;
/// Publishing a manifest is retried this many times when blobs are collected under it.
const PUBLISH_ATTEMPTS: u32 = 3;

#[derive(Deserialize)]
struct HasResp {
    missing: Vec<String>,
}

#[derive(Deserialize)]
struct StartMpResp {
    #[serde(rename = "uploadId")]
    upload_id: String,
}

#[derive(Serialize, Deserialize)]
struct PartInfo {
    #[serde(rename = "partNumber")]
    part_number: usize,
    etag: String,
}

#[derive(Serialize)]
struct CompleteMpReq {
    parts: Vec<PartInfo>,
}

/// A blob in the local store, with its size on disk.
#[derive(Debug, Clone, Copy)]
struct LocalBlob {
    hash: BlobHash,
    size: u64,
}

pub async fn push_manifest(
    manifest_path: &Path,
    store_dir: &Path,
    remote_url: &str,
    auth: &HttpAuth,
    manifest_name: Option<&str>,
    concurrency: usize,
) -> Result<()> {
    let t0 = Instant::now();
    let remote = remote_url.trim_end_matches('/').to_owned();
    let manifest = Manifest::read_from_file(manifest_path)?;

    // Collect unique underlying blobs (packs + standalone large blobs).
    let mut seen = HashSet::new();
    let mut blobs: Vec<LocalBlob> = Vec::new();
    for e in &manifest.entries {
        if let EntryKind::File {
            blob_hash, size, ..
        } = e.kind
            && size > 0
            && seen.insert(blob_hash)
        {
            let p = blob_path(store_dir, &blob_hash);
            let actual_len = std::fs::metadata(&p)
                .with_context(|| format!("stat local blob {}", p.display()))?
                .len();
            blobs.push(LocalBlob {
                hash: blob_hash,
                size: actual_len,
            });
        }
    }

    let http = build_http_client(concurrency, auth)?;
    upload_missing(&http, &remote, store_dir, &blobs, concurrency).await?;

    // Publish the manifest itself if named. A 409 means blobs it references were collected
    // after the has-check confirmed them (RFD0003): check and upload again, then republish.
    if let Some(name) = manifest_name {
        let bytes = tokio::fs::read(manifest_path).await?;
        let url = format!("{remote}/m/{name}");
        for attempt in 1..=PUBLISH_ATTEMPTS {
            let resp = http.put(&url).body(bytes.clone()).send().await?;
            if resp.status().is_success() {
                break;
            }
            if resp.status() != reqwest::StatusCode::CONFLICT || attempt == PUBLISH_ATTEMPTS {
                bail!("PUT {url} returned {}", resp.status());
            }
            eprintln!("PUT {url}: blobs were collected meanwhile, uploading them again");
            upload_missing(&http, &remote, store_dir, &blobs, concurrency).await?;
        }
        eprintln!("uploaded manifest -> {url}");
    }

    eprintln!("push complete in {:.2}s", t0.elapsed().as_secs_f64());
    Ok(())
}

/// Asks the remote which of `blobs` it is missing and uploads those.
async fn upload_missing(
    http: &reqwest::Client,
    remote: &str,
    store_dir: &Path,
    blobs: &[LocalBlob],
    concurrency: usize,
) -> Result<()> {
    let t0 = Instant::now();
    let remote = remote.to_owned();
    // 1. Check which blobs are missing on remote in batches of 150.
    let mut missing_set: HashSet<BlobHash> = HashSet::new();
    let sem_has = Arc::new(Semaphore::new(16));
    let mut has_handles = Vec::new();
    for chunk in blobs.chunks(150) {
        let hashes: Vec<String> = chunk.iter().map(|b| b.hash.to_hex()).collect();
        let client = http.clone();
        let url = format!("{remote}/has");
        let sem = sem_has.clone();
        has_handles.push(tokio::spawn(async move {
            let _permit = sem.acquire().await?;
            let resp = client.post(&url).json(&hashes).send().await?;
            if !resp.status().is_success() {
                bail!("POST {url} returned {}", resp.status());
            }
            let body: HasResp = resp.json().await?;
            Ok::<Vec<String>, anyhow::Error>(body.missing)
        }));
    }
    for h in has_handles {
        for hex in h.await?? {
            missing_set.insert(BlobHash::from_hex(&hex)?);
        }
    }

    let to_upload: Vec<LocalBlob> = blobs
        .iter()
        .copied()
        .filter(|b| missing_set.contains(&b.hash))
        .collect();
    let total_missing_bytes: u64 = to_upload.iter().map(|b| b.size).sum();
    let check_secs = t0.elapsed().as_secs_f64();
    eprintln!(
        "has-check: {} / {} blobs missing ({:.1} MiB to upload) in {:.2}s",
        to_upload.len(),
        blobs.len(),
        total_missing_bytes as f64 / (1024.0 * 1024.0),
        check_secs
    );

    // 2. Upload missing blobs concurrently.
    let sem = Arc::new(Semaphore::new(concurrency));
    let done_count = Arc::new(AtomicU64::new(0));
    let done_bytes = Arc::new(AtomicU64::new(0));
    let total_count = to_upload.len() as u64;
    let store_dir = Arc::new(store_dir.to_path_buf());

    let mut handles = Vec::with_capacity(to_upload.len());
    for LocalBlob { hash, size } in to_upload {
        let sem = sem.clone();
        let client = http.clone();
        let remote = remote.clone();
        let store_dir = store_dir.clone();
        let done_count = done_count.clone();
        let done_bytes = done_bytes.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire().await?;
            let path = blob_path(&store_dir, &hash);
            upload_one(&client, &remote, hash, size, &path).await?;
            let c = done_count.fetch_add(1, Ordering::Relaxed) + 1;
            let b = done_bytes.fetch_add(size, Ordering::Relaxed) + size;
            if c.is_multiple_of(500) || c == total_count {
                eprintln!(
                    "  uploaded {c}/{total_count} blobs ({:.1} MiB)",
                    b as f64 / (1024.0 * 1024.0)
                );
            }
            Ok::<(), anyhow::Error>(())
        }));
    }

    for h in handles {
        h.await??;
    }
    Ok(())
}

async fn upload_one(
    client: &reqwest::Client,
    remote: &str,
    hash: BlobHash,
    size: u64,
    path: &Path,
) -> Result<()> {
    let hex = hash.to_hex();
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("read {}", path.display()))?;

    if size <= MULTIPART_THRESHOLD {
        let url = format!("{remote}/b/{hex}");
        let mut attempt = 1;
        loop {
            let failure = match client.put(&url).body(bytes.clone()).send().await {
                Ok(r) if r.status().is_success() => return Ok(()),
                Ok(r) => anyhow::anyhow!("PUT {url} returned {}", r.status()),
                Err(e) => anyhow::Error::from(e).context(format!("PUT {url}")),
            };
            if attempt == UPLOAD_ATTEMPTS {
                return Err(failure);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100 * u64::from(attempt))).await;
            attempt += 1;
        }
    }

    let start_url = format!("{remote}/mp/{hex}/start");
    let start_resp: StartMpResp = client
        .post(&start_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let encoded_id = url_encode(&start_resp.upload_id);

    let mut parts = Vec::new();
    for (idx, chunk) in bytes.chunks(PART_SIZE).enumerate() {
        let part_num = idx + 1;
        let part_url = format!("{remote}/mp/{hex}/{encoded_id}/{part_num}");
        let part: PartInfo = client
            .put(&part_url)
            .body(chunk.to_vec())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        parts.push(part);
    }

    let complete_url = format!("{remote}/mp/{hex}/{encoded_id}/complete");
    client
        .post(&complete_url)
        .json(&CompleteMpReq { parts })
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

/// A CloudCache remote's tree API, with the credentials to reach it.
#[derive(Debug, Clone, Copy)]
pub struct Remote<'a> {
    url: &'a str,
    auth: &'a HttpAuth,
}

impl<'a> Remote<'a> {
    pub fn new(url: &'a str, auth: &'a HttpAuth) -> Self {
        Self {
            url: url.trim_end_matches('/'),
            auth,
        }
    }

    /// Uploads a tree's missing blobs from `store_dir` and publishes its manifest as `name`.
    pub async fn push_manifest(
        &self,
        manifest_path: &Path,
        store_dir: &Path,
        name: &str,
    ) -> Result<()> {
        push_manifest(
            manifest_path,
            store_dir,
            self.url,
            self.auth,
            Some(name),
            64,
        )
        .await
    }

    fn manifest_url(&self, name: &str) -> String {
        format!("{}/m/{name}", self.url)
    }

    /// Whether the remote has a tree by this name; looking it up keeps it from expiring.
    pub async fn manifest_exists(&self, name: &str) -> Result<bool> {
        let url = self.manifest_url(name);
        let resp = build_http_client(4, self.auth)?.head(&url).send().await?;
        if resp.status().is_success() {
            Ok(true)
        } else if resp.status() == reqwest::StatusCode::NOT_FOUND {
            Ok(false)
        } else {
            bail!("HEAD {url} returned {}", resp.status());
        }
    }

    /// Fetches the remote's current version of a named tree. Never cached locally: a name can be
    /// republished with other contents, and only the version the remote serves has its blobs kept.
    pub async fn fetch_manifest(&self, name: &str) -> Result<Manifest> {
        let url = self.manifest_url(name);
        let resp = build_http_client(4, self.auth)?.get(&url).send().await?;
        if !resp.status().is_success() {
            bail!("GET {url} returned {}", resp.status());
        }
        let bytes = resp.bytes().await?;
        Manifest::from_bytes(&bytes).with_context(|| format!("decode manifest {name}"))
    }
}

fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use http_body_util::{BodyExt, Full};
    use hyper::body::{Bytes, Incoming};
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use parking_lot::Mutex;
    use tokio::net::TcpListener;

    use super::push_manifest;
    use crate::blob_store::HttpAuth;
    use crate::manifest::{IngestOptions, ingest_dir};

    /// A remote whose first has-check claims every blob present, and whose first publish then
    /// finds them collected: what a collection between the two looks like to a client.
    #[derive(Default)]
    struct Remote {
        has_checks: u32,
        publishes: u32,
        stored: HashSet<String>,
    }

    async fn handle(req: Request<Incoming>, remote: Arc<Mutex<Remote>>) -> Response<Full<Bytes>> {
        let path = req.uri().path().to_owned();
        let method = req.method().clone();
        let body = req
            .into_body()
            .collect()
            .await
            .map(|b| b.to_bytes())
            .unwrap_or_default();
        let mut r = remote.lock();
        let (status, reply) = match (method, path.as_str()) {
            (Method::POST, "/has") => {
                r.has_checks += 1;
                let asked: Vec<String> = serde_json::from_slice(&body).unwrap_or_default();
                let missing: Vec<&String> = if r.has_checks == 1 {
                    Vec::new()
                } else {
                    asked.iter().filter(|h| !r.stored.contains(*h)).collect()
                };
                (
                    StatusCode::OK,
                    serde_json::json!({ "missing": missing }).to_string(),
                )
            }
            (Method::PUT, p) if p.starts_with("/b/") => {
                r.stored.insert(p["/b/".len()..].to_owned());
                (StatusCode::OK, String::new())
            }
            (Method::PUT, p) if p.starts_with("/m/") => {
                r.publishes += 1;
                if r.stored.is_empty() {
                    (StatusCode::CONFLICT, String::new())
                } else {
                    (StatusCode::OK, String::new())
                }
            }
            _ => (StatusCode::NOT_FOUND, String::new()),
        };
        let mut resp = Response::new(Full::new(Bytes::from(reply)));
        *resp.status_mut() = status;
        resp
    }

    #[tokio::test]
    async fn a_publish_that_finds_blobs_collected_uploads_them_again() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(src.join("pkg")).unwrap();
        std::fs::write(src.join("pkg/index.js"), "export const x = 1;\n").unwrap();
        let store = dir.path().join("store");
        let manifest = dir.path().join("tree.ccfs");
        ingest_dir(&src, &store, &manifest, IngestOptions::DEFAULT).unwrap();

        let remote = Arc::new(Mutex::new(Remote::default()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = remote.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let r = served.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let r = r.clone();
                        async move { Ok::<_, std::convert::Infallible>(handle(req, r).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let auth = HttpAuth::default();
        push_manifest(&manifest, &store, &url, &auth, Some("pnpm-tree"), 4)
            .await
            .unwrap();
        let r = remote.lock();
        assert_eq!(r.publishes, 2, "the 409 is retried once");
        assert_eq!(r.has_checks, 2, "the retry checks the blobs again");
        assert!(
            !r.stored.is_empty(),
            "the collected blobs are uploaded again"
        );
    }
}
