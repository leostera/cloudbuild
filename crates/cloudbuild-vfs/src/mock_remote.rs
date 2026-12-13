use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use crate::manifest::{BlobHash, blob_path};

struct MockState {
    store_dir: PathBuf,
    latency: Duration,
    gets: AtomicU64,
    puts: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    tmp_seq: AtomicU64,
}

pub async fn run_mock_remote(store_dir: PathBuf, addr: SocketAddr, latency_ms: u64) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    eprintln!(
        "mock-remote listening on http://{} (latency={}ms)",
        listener.local_addr()?,
        latency_ms
    );
    serve(listener, store_dir, Duration::from_millis(latency_ms)).await
}

/// Serves the remote's API (blobs, `/has`, named manifests) from `store_dir` on `listener`.
async fn serve(listener: TcpListener, store_dir: PathBuf, latency: Duration) -> Result<()> {
    tokio::fs::create_dir_all(&store_dir).await?;
    let state = Arc::new(MockState {
        store_dir,
        latency,
        gets: AtomicU64::new(0),
        puts: AtomicU64::new(0),
        bytes_sent: AtomicU64::new(0),
        bytes_received: AtomicU64::new(0),
        tmp_seq: AtomicU64::new(0),
    });

    loop {
        let (stream, _) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let io = TokioIo::new(stream);
        let st = state.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |req| handle(req, st.clone()));
            let _ = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(io, svc)
                .await;
        });
    }
}

type Reply = Response<Full<Bytes>>;

/// A response; built directly, so it cannot fail like `Response::builder()` can.
fn reply(status: StatusCode, body: impl Into<Bytes>) -> Reply {
    let mut response = Response::new(Full::new(body.into()));
    *response.status_mut() = status;
    response
}

async fn handle(
    req: Request<Incoming>,
    state: Arc<MockState>,
) -> Result<Reply, std::convert::Infallible> {
    let path = req.uri().path().to_owned();
    let method = req.method().clone();
    if method == Method::GET && path == "/stats" {
        return Ok(stats(&state));
    }
    if !state.latency.is_zero() {
        tokio::time::sleep(state.latency).await;
    }
    if method == Method::POST && path == "/has" {
        return Ok(has(&state, req).await);
    }
    if let Some(name) = path.strip_prefix("/m/") {
        return Ok(manifest(&state, name, req).await);
    }
    let Some(hex) = path.strip_prefix("/b/") else {
        return Ok(reply(StatusCode::NOT_FOUND, "not found"));
    };
    let Ok(hash) = BlobHash::from_hex(hex) else {
        return Ok(reply(StatusCode::BAD_REQUEST, "bad hash"));
    };
    let file_path = blob_path(&state.store_dir, &hash);
    let response = if method == Method::GET {
        get_blob(&state, &file_path).await
    } else if method == Method::HEAD {
        let exists = tokio::fs::try_exists(&file_path).await.unwrap_or(false);
        let status = if exists {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        };
        reply(status, Bytes::new())
    } else if method == Method::PUT {
        put_file(&state, &file_path, req).await
    } else {
        reply(StatusCode::METHOD_NOT_ALLOWED, Bytes::new())
    };
    Ok(response)
}

fn stats(state: &MockState) -> Reply {
    let body = format!(
        "{{\"gets\":{},\"puts\":{},\"bytes_sent\":{},\"bytes_received\":{}}}\n",
        state.gets.load(Ordering::Relaxed),
        state.puts.load(Ordering::Relaxed),
        state.bytes_sent.load(Ordering::Relaxed),
        state.bytes_received.load(Ordering::Relaxed),
    );
    let mut response = reply(StatusCode::OK, body);
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    response
}

async fn get_blob(state: &MockState, file_path: &Path) -> Reply {
    match tokio::fs::read(file_path).await {
        Ok(data) => {
            state.gets.fetch_add(1, Ordering::Relaxed);
            state
                .bytes_sent
                .fetch_add(data.len() as u64, Ordering::Relaxed);
            reply(StatusCode::OK, data)
        }
        Err(_) => reply(StatusCode::NOT_FOUND, "missing"),
    }
}

/// `/has`: which of the posted blob hashes the store does not have.
async fn has(state: &MockState, req: Request<Incoming>) -> Reply {
    let Ok(collected) = req.into_body().collect().await else {
        return reply(StatusCode::BAD_REQUEST, "read error");
    };
    let Ok(asked) = serde_json::from_slice::<Vec<String>>(&collected.to_bytes()) else {
        return reply(StatusCode::BAD_REQUEST, "expected a JSON array of hashes");
    };
    let mut missing = Vec::new();
    for hex in asked {
        let present = match BlobHash::from_hex(&hex) {
            Ok(hash) => tokio::fs::try_exists(blob_path(&state.store_dir, &hash))
                .await
                .unwrap_or(false),
            Err(_) => false,
        };
        if !present {
            missing.push(hex);
        }
    }
    reply(
        StatusCode::OK,
        serde_json::json!({ "missing": missing }).to_string(),
    )
}

/// `/m/<name>`: named tree manifests, kept under `<store>/manifests/`.
async fn manifest(state: &MockState, name: &str, req: Request<Incoming>) -> Reply {
    let valid = !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid || name.starts_with('.') {
        return reply(StatusCode::BAD_REQUEST, "invalid manifest name");
    }
    let file_path = state.store_dir.join("manifests").join(name);
    let method = req.method().clone();
    if method == Method::GET {
        get_blob(state, &file_path).await
    } else if method == Method::HEAD {
        let exists = tokio::fs::try_exists(&file_path).await.unwrap_or(false);
        let status = if exists {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        };
        reply(status, Bytes::new())
    } else if method == Method::PUT {
        put_file(state, &file_path, req).await
    } else {
        reply(StatusCode::METHOD_NOT_ALLOWED, Bytes::new())
    }
}

async fn put_file(state: &MockState, file_path: &Path, req: Request<Incoming>) -> Reply {
    let Ok(collected) = req.into_body().collect().await else {
        return reply(StatusCode::BAD_REQUEST, "read error");
    };
    let bytes = collected.to_bytes();
    if let Some(p) = file_path.parent() {
        let _ = tokio::fs::create_dir_all(p).await;
    }
    // A temp file per request: concurrent puts of one blob must not write into each other's.
    let seq = state.tmp_seq.fetch_add(1, Ordering::Relaxed);
    let tmp = file_path.with_extension(format!("tmp.{seq}"));
    if tokio::fs::write(&tmp, &bytes).await.is_ok()
        && tokio::fs::rename(&tmp, file_path).await.is_ok()
    {
        state.puts.fetch_add(1, Ordering::Relaxed);
        state
            .bytes_received
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        reply(StatusCode::OK, "ok")
    } else {
        let _ = tokio::fs::remove_file(&tmp).await;
        reply(StatusCode::INTERNAL_SERVER_ERROR, "write failed")
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::net::TcpListener;

    use super::serve;
    use crate::blob_store::HttpAuth;
    use crate::manifest::{IngestOptions, ingest_dir};
    use crate::push::{Remote, push_manifest};

    #[tokio::test]
    async fn a_tree_pushed_to_the_mock_can_be_looked_up_and_fetched() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(src.join("pkg")).unwrap();
        std::fs::write(src.join("pkg/index.js"), "export const x = 1;\n").unwrap();
        let store = dir.path().join("store");
        let manifest = dir.path().join("tree.ccfs");
        ingest_dir(&src, &store, &manifest, IngestOptions::DEFAULT).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(serve(listener, dir.path().join("remote"), Duration::ZERO));

        let auth = HttpAuth::default();
        push_manifest(&manifest, &store, &url, &auth, Some("pnpm-tree"), 4)
            .await
            .unwrap();
        let remote = Remote::new(&url, &auth);
        assert!(remote.manifest_exists("pnpm-tree").await.unwrap());
        assert!(!remote.manifest_exists("pnpm-other").await.unwrap());
        let fetched = remote.fetch_manifest("pnpm-tree").await.unwrap();
        assert!(!fetched.entries.is_empty());
    }
}
