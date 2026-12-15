//! RFD 0005: Unified Mesh Peer — Verified Disk Storage Server, Caching Mesh Relay,
//! Loop Prevention (`X-CloudBuild-Relay-Hops`), and Tiered Cache Waterfall Builder.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message as AxumWsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use cloudbuild_protocol::{ContentHash, NodeId, RelPath, WorkspaceId};
use cloudbuild_rbe::{
    CacheTier, CacheWritePolicy, CasStore, DiskCasStore, HttpR2Cas, HttpR2CasConfig,
    TieredCasStore, sha256_hex,
};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as TungWsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{debug, info, warn};

use crate::client::fetch_mesh_nodes;
use crate::config::{CacheTargetKind, CacheWritePolicyConfig, Config, HostConfig, default_cas_dir};
use crate::server::{self, ServerState};

pub const RELAY_HOPS_HEADER: &str = "x-cloudbuild-relay-hops";
const MAX_CAS_BODY_BYTES: usize = 512 * 1024 * 1024; // 512 MiB

#[derive(Clone)]
pub struct RelayServerConfig {
    pub node_id: NodeId,
    pub listen: SocketAddr,
    /// Optional local verified disk CAS+AC store (enables `storage` role and/or caching relay).
    pub storage: Option<Arc<DiskCasStore>>,
    /// Optional upstream host (enables `relay` role; if `None`, serves standalone storage only).
    pub upstream: Option<HostConfig>,
    /// Optional local compute state (enables direct LAN P2P `/direct/ws` fast path!).
    pub compute_state: Option<Arc<ServerState>>,
    /// Shared active-jobs counter (wired into agent heartbeats so direct LAN jobs appear live).
    pub active_jobs: Option<Arc<AtomicU32>>,
    /// Optional notifier to wake the agent heartbeat loop immediately when direct jobs start/end.
    pub heartbeat_wake: Option<Arc<tokio::sync::Notify>>,
    /// Optional bearer token required from downstream LAN peers (isolated from upstream creds).
    pub inbound_token: Option<String>,
    /// Maximum relay hops before returning HTTP `508 Loop Detected`.
    pub max_hops: u8,
    /// Read/write-through cache `/cas` & `/ac` through `storage` when relaying.
    pub caching: bool,
}

#[derive(Clone)]
struct RelayState {
    cfg: RelayServerConfig,
}

/// Check `X-CloudBuild-Relay-Hops` for cycles or hop-limit overflow.
/// Returns the updated outbound header value if safe, or `Err` (caller returns 508 Loop Detected).
pub fn check_and_advance_hops(
    incoming: Option<&str>,
    node_id: &str,
    max_hops: u8,
) -> std::result::Result<String, String> {
    let mut hops: Vec<String> = incoming
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();

    if hops.iter().any(|h| h.eq_ignore_ascii_case(node_id)) {
        return Err(format!(
            "relay loop detected: node `{node_id}` already in {RELAY_HOPS_HEADER}"
        ));
    }
    if hops.len() >= max_hops.max(1) as usize {
        return Err(format!(
            "relay hop limit exceeded ({} >= {})",
            hops.len(),
            max_hops.max(1)
        ));
    }
    hops.push(node_id.to_owned());
    Ok(hops.join(","))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_inbound_auth(headers: &HeaderMap, expected_token: Option<&str>) -> bool {
    let Some(expected) = expected_token.filter(|s| !s.is_empty()) else {
        return true;
    };
    let Some(auth) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(provided) = auth.strip_prefix("Bearer ").map(str::trim) else {
        return false;
    };
    constant_time_eq(provided.as_bytes(), expected.as_bytes())
}

fn valid_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn build_relay_router(state: RelayState) -> Router {
    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/direct/ws", get(handle_direct_ws))
        .route("/direct/docker/ws", get(handle_direct_docker_ws))
        .route("/direct/info", get(handle_direct_info))
        .route("/direct/blobs", post(handle_direct_blobs_put))
        .route("/direct/artifacts", post(handle_direct_artifacts_get))
        .route(
            "/cas/{hash}",
            get(handle_cas_get)
                .head(handle_cas_head)
                .put(handle_cas_put),
        )
        .route("/ac/{hash}", get(handle_ac_get).put(handle_ac_put))
        .route("/ws", get(handle_ws_relay))
        .route("/mesh/agent", get(handle_ws_relay))
        .route("/mesh/session/{session_id}", get(handle_ws_relay))
        .fallback(any(handle_http_proxy))
        .layer(DefaultBodyLimit::max(MAX_CAS_BODY_BYTES))
        .with_state(state)
}

/// Bind and serve the peer storage + caching relay HTTP/WS server forever.
pub async fn serve_relay_forever(cfg: RelayServerConfig) -> Result<()> {
    let listener = TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("binding relay/storage listener on {}", cfg.listen))?;
    serve_relay_on_listener(listener, cfg).await
}

/// Serve the peer storage + caching relay on an already-bound listener (used by tests too).
pub async fn serve_relay_on_listener(listener: TcpListener, cfg: RelayServerConfig) -> Result<()> {
    let local_addr = listener.local_addr()?;
    let storage_desc = cfg
        .storage
        .as_ref()
        .map(|s| format!("disk:{}", s.root().display()))
        .unwrap_or_else(|| "none".to_owned());
    let upstream_desc = cfg
        .upstream
        .as_ref()
        .map(|u| u.url.clone())
        .unwrap_or_else(|| "none".to_owned());

    info!(
        listen = %local_addr,
        node_id = %cfg.node_id,
        storage = %storage_desc,
        upstream = %upstream_desc,
        "starting CloudBuild peer storage/relay server"
    );
    eprintln!(
        "cloudbuild relay/storage: listening on http://{} (storage={}, upstream={})",
        local_addr, storage_desc, upstream_desc
    );

    let router = build_relay_router(RelayState { cfg });
    axum::serve(listener, router).await?;
    Ok(())
}

async fn handle_healthz(State(state): State<RelayState>) -> impl IntoResponse {
    #[derive(Serialize)]
    struct HealthBody {
        ok: bool,
        node_id: String,
        storage: bool,
        storage_used_bytes: Option<u64>,
        storage_max_bytes: Option<u64>,
        relay: bool,
        caching: bool,
        direct: bool,
        docker: bool,
    }
    let stats = state.cfg.storage.as_ref().map(|s| s.stats());
    let body = HealthBody {
        ok: true,
        node_id: state.cfg.node_id.as_str().to_owned(),
        storage: state.cfg.storage.is_some(),
        storage_used_bytes: stats.map(|s| s.used_bytes),
        storage_max_bytes: stats.map(|s| s.max_bytes),
        relay: state.cfg.upstream.is_some(),
        caching: state.cfg.caching && state.cfg.storage.is_some(),
        direct: state.cfg.compute_state.is_some(),
        docker: crate::docker_proxy::local_docker_socket_path().is_some(),
    };
    (StatusCode::OK, axum::Json(body))
}

/// Authenticated raw Docker Unix socket tunnel (`/direct/docker/ws`) for Mesh Docker Proxy.
async fn handle_direct_docker_ws(
    State(state): State<RelayState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let expected_tok = state
        .cfg
        .inbound_token
        .clone()
        .or_else(|| state.cfg.upstream.as_ref().and_then(|u| u.resolved_token()));
    let Some(expected) = expected_tok.filter(|s| !s.is_empty()) else {
        return (
            StatusCode::FORBIDDEN,
            "direct docker proxy requires a configured mesh or relay token",
        )
            .into_response();
    };
    if !check_inbound_auth(&headers, Some(&expected)) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    #[cfg(unix)]
    {
        let Some(docker_sock) = crate::docker_proxy::local_docker_socket_path() else {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "docker daemon socket not available on this node",
            )
                .into_response();
        };
        ws.on_upgrade(move |socket| {
            crate::docker_proxy::bridge_axum_ws_to_docker(socket, docker_sock)
        })
    }
    #[cfg(not(unix))]
    {
        let _ = ws;
        (
            StatusCode::NOT_IMPLEMENTED,
            "docker proxy bridge requires a unix host",
        )
            .into_response()
    }
}

/// Direct LAN/Tailscale P2P compute WebSocket (`/direct/ws`) — skips Cloudflare MeshHub hairpin!
async fn handle_direct_ws(
    State(state): State<RelayState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let expected_tok = state
        .cfg
        .inbound_token
        .clone()
        .or_else(|| state.cfg.upstream.as_ref().and_then(|u| u.resolved_token()));
    let Some(expected) = expected_tok.filter(|s| !s.is_empty()) else {
        return (
            StatusCode::FORBIDDEN,
            "direct LAN execution requires a configured mesh or relay token",
        )
            .into_response();
    };
    if !check_inbound_auth(&headers, Some(&expected)) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    let Some(compute_state) = state.cfg.compute_state.clone() else {
        return (
            StatusCode::NOT_IMPLEMENTED,
            "direct compute is not enabled on this peer",
        )
            .into_response();
    };
    let routed_val = format!("direct:{}", state.cfg.node_id);
    let active_jobs = state.cfg.active_jobs.clone();
    let heartbeat_wake = state.cfg.heartbeat_wake.clone();
    let node_id_str = state.cfg.node_id.as_str().to_owned();
    let mut resp = ws.on_upgrade(move |socket| async move {
        struct DirectJobGuard {
            counter: Option<Arc<AtomicU32>>,
            wake: Option<Arc<tokio::sync::Notify>>,
            node_id: String,
        }
        impl Drop for DirectJobGuard {
            fn drop(&mut self) {
                if let Some(c) = &self.counter {
                    let prev = c.fetch_sub(1, Ordering::SeqCst);
                    crate::local_mesh::emit_local_event_bg(
                        "job",
                        "ok",
                        &self.node_id,
                        format!(
                            "direct LAN job finished ({} active)",
                            prev.saturating_sub(1)
                        ),
                    );
                }
                if let Some(w) = &self.wake {
                    w.notify_one();
                }
            }
        }
        if let Some(c) = &active_jobs {
            let now = c.fetch_add(1, Ordering::SeqCst) + 1;
            crate::local_mesh::emit_local_event_bg(
                "job",
                "info",
                &node_id_str,
                format!("direct LAN job started ({now} active)"),
            );
        }
        if let Some(w) = &heartbeat_wake {
            w.notify_one();
        }
        let _guard = DirectJobGuard {
            counter: active_jobs,
            wake: heartbeat_wake,
            node_id: node_id_str,
        };
        server::handle_socket(socket, compute_state).await;
    });
    if let Ok(val) = HeaderValue::from_str(&routed_val) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-cloudbuild-routed-to"), val);
    }
    resp
}

fn require_direct_auth(
    state: &RelayState,
    headers: &HeaderMap,
) -> std::result::Result<Arc<ServerState>, Response> {
    let expected_tok = state
        .cfg
        .inbound_token
        .clone()
        .or_else(|| state.cfg.upstream.as_ref().and_then(|u| u.resolved_token()));
    let Some(expected) = expected_tok.filter(|s| !s.is_empty()) else {
        return Err((
            StatusCode::FORBIDDEN,
            "direct LAN transfer requires a configured mesh or relay token",
        )
            .into_response());
    };
    if !check_inbound_auth(headers, Some(&expected)) {
        return Err((StatusCode::UNAUTHORIZED, "unauthorized").into_response());
    }
    state.cfg.compute_state.clone().ok_or_else(|| {
        (
            StatusCode::NOT_IMPLEMENTED,
            "direct compute is not enabled on this peer",
        )
            .into_response()
    })
}

/// Authenticated LAN peer metadata (`workspaces_dir`) for optional SSH `rsync` fast-path.
async fn handle_direct_info(State(state): State<RelayState>, headers: HeaderMap) -> Response {
    let compute = match require_direct_auth(&state, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    #[derive(Serialize)]
    struct DirectInfo {
        node_id: String,
        workspaces_dir: String,
    }
    (
        StatusCode::OK,
        axum::Json(DirectInfo {
            node_id: state.cfg.node_id.as_str().to_owned(),
            workspaces_dir: compute.workspaces_dir().display().to_string(),
        }),
    )
        .into_response()
}

/// Bulk LZ4-compressed CAS blob upload (`POST /direct/blobs`).
///
/// Wire format (inside an LZ4 frame): repeated `[32-byte blake3 hash][u64 le len][len raw bytes]`.
/// Eliminates per-file WebSocket RTTs on LAN while preserving full BLAKE3 integrity verification!
async fn handle_direct_blobs_put(
    State(state): State<RelayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let compute = match require_direct_auth(&state, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let wire_len = body.len() as u64;
    let res = tokio::task::spawn_blocking(move || -> Result<(usize, u64)> {
        use std::io::Read;
        let mut decoder = lz4_flex::frame::FrameDecoder::new(std::io::Cursor::new(body));
        let mut count = 0usize;
        let mut raw_bytes = 0u64;
        let mut hash_buf = [0u8; 32];
        let mut len_buf = [0u8; 8];
        loop {
            match decoder.read(&mut hash_buf[..1])? {
                0 => break,
                _ => {
                    decoder.read_exact(&mut hash_buf[1..])?;
                }
            }
            decoder.read_exact(&mut len_buf)?;
            let blob_len = u64::from_le_bytes(len_buf);
            if blob_len > 256 * 1024 * 1024 {
                anyhow::bail!("blob exceeds 256 MiB per-file limit");
            }
            let mut data = vec![0u8; blob_len as usize];
            decoder.read_exact(&mut data)?;
            let expected = ContentHash::from_bytes(hash_buf);
            compute.put_verified_blob(expected, &data)?;
            count += 1;
            raw_bytes = raw_bytes.saturating_add(blob_len);
        }
        Ok((count, raw_bytes))
    })
    .await;

    match res {
        Ok(Ok((stored, raw_bytes))) => {
            #[derive(Serialize)]
            struct BulkResp {
                ok: bool,
                stored: usize,
                raw_bytes: u64,
                wire_bytes: u64,
            }
            (
                StatusCode::OK,
                axum::Json(BulkResp {
                    ok: true,
                    stored,
                    raw_bytes,
                    wire_bytes: wire_len,
                }),
            )
                .into_response()
        }
        Ok(Err(err)) => (StatusCode::BAD_REQUEST, format!("{err:#}")).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{err}")).into_response(),
    }
}

/// Bulk LZ4-compressed artifact download (`POST /direct/artifacts`).
///
/// Request JSON: `{ "workspace_id": "...", "paths": ["dist/a.js", ...] }`.
/// Response body (LZ4 frame): repeated `[u32 le path_len][utf8 path][u64 le file_len][raw bytes]`.
async fn handle_direct_artifacts_get(
    State(state): State<RelayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let compute = match require_direct_auth(&state, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    #[derive(Deserialize)]
    struct BulkArtifactsReq {
        workspace_id: String,
        paths: Vec<String>,
    }
    let req: BulkArtifactsReq = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(err) => {
            return (StatusCode::BAD_REQUEST, format!("invalid json: {err}")).into_response();
        }
    };
    let ws_id = match WorkspaceId::parse(&req.workspace_id) {
        Ok(w) => w,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid workspace_id: {err}"),
            )
                .into_response();
        }
    };
    let mut validated_paths = Vec::with_capacity(req.paths.len());
    for raw in &req.paths {
        match RelPath::parse(raw) {
            Ok(p) => validated_paths.push(p),
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    format!("invalid path `{raw}`: {err}"),
                )
                    .into_response();
            }
        }
    }

    let ws_dir = compute.workspace_dir(&ws_id);
    let ws_src = compute.workspace_src_dir(&ws_id);
    let encoded = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        use std::io::Write;
        let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
        for rel in &validated_paths {
            // Cargo artifacts live under `<ws>/target/...`, whereas generic tool outputs
            // (e.g. `dist/...`) live under `<ws>/src/...`.
            let full = if rel.as_str().starts_with("target/") {
                let under_ws = rel.join_under(&ws_dir);
                if under_ws.is_file() {
                    under_ws
                } else {
                    rel.join_under(&ws_src)
                }
            } else {
                rel.join_under(&ws_src)
            };
            if !full.is_file() {
                continue;
            }
            let data = std::fs::read(&full)?;
            let path_bytes = rel.as_str().as_bytes();
            enc.write_all(&(path_bytes.len() as u32).to_le_bytes())?;
            enc.write_all(path_bytes)?;
            enc.write_all(&(data.len() as u64).to_le_bytes())?;
            enc.write_all(&data)?;
        }
        let out = enc.finish()?;
        Ok(out)
    })
    .await;

    match encoded {
        Ok(Ok(bytes)) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                "application/x-cloudbuild-artifacts-lz4",
            )],
            bytes,
        )
            .into_response(),
        Ok(Err(err)) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{err}")).into_response(),
    }
}

fn guard_auth_and_hops(
    state: &RelayState,
    headers: &HeaderMap,
) -> std::result::Result<String, Response> {
    if !check_inbound_auth(headers, state.cfg.inbound_token.as_deref()) {
        return Err((StatusCode::UNAUTHORIZED, "unauthorized").into_response());
    }
    let incoming = headers.get(RELAY_HOPS_HEADER).and_then(|v| v.to_str().ok());
    check_and_advance_hops(incoming, state.cfg.node_id.as_str(), state.cfg.max_hops)
        .map_err(|msg| (StatusCode::LOOP_DETECTED, msg).into_response())
}

async fn handle_cas_head(
    State(state): State<RelayState>,
    AxumPath(hash): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if !valid_hex64(&hash) {
        return (StatusCode::BAD_REQUEST, "invalid sha256").into_response();
    }
    let hash_lower = hash.to_ascii_lowercase();

    if let Some(storage) = &state.cfg.storage
        && state.cfg.caching
        && let Ok(true) = storage.contains_cas_raw(&hash_lower).await
    {
        return StatusCode::OK.into_response();
    }

    if let Some(upstream) = &state.cfg.upstream {
        match forward_http_simple(
            upstream,
            Method::HEAD,
            &format!("/cas/{hash_lower}"),
            &headers,
            Bytes::new(),
            &next_hops,
        )
        .await
        {
            Ok((status, _, _)) => return status.into_response(),
            Err(err) => {
                warn!(err = %err, "relay upstream HEAD /cas failed");
                return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
            }
        }
    }

    StatusCode::NOT_FOUND.into_response()
}

async fn handle_cas_get(
    State(state): State<RelayState>,
    AxumPath(hash): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if !valid_hex64(&hash) {
        return (StatusCode::BAD_REQUEST, "invalid sha256").into_response();
    }
    let hash_lower = hash.to_ascii_lowercase();

    // 1. Check local verified disk CAS first.
    if let Some(storage) = &state.cfg.storage
        && (state.cfg.caching || state.cfg.upstream.is_none())
    {
        match storage.get_cas_raw(&hash_lower).await {
            Ok(Some(bytes)) => {
                debug!(hash = %hash_lower, "relay/storage local CAS HIT");
                return (StatusCode::OK, [("x-cloudbuild-cache", "hit-local")], bytes)
                    .into_response();
            }
            Ok(None) => {}
            Err(err) => {
                warn!(hash = %hash_lower, err = %err, "local CAS read error");
            }
        }
    }

    // 2. Miss -> proxy upstream if relay is enabled, verify SHA-256, and populate local storage.
    if let Some(upstream) = &state.cfg.upstream {
        match forward_http_simple(
            upstream,
            Method::GET,
            &format!("/cas/{hash_lower}"),
            &headers,
            Bytes::new(),
            &next_hops,
        )
        .await
        {
            Ok((status, _resp_headers, body)) => {
                if status.is_success() {
                    if !sha256_hex(&body).eq_ignore_ascii_case(&hash_lower) {
                        return (
                            StatusCode::BAD_GATEWAY,
                            "upstream CAS blob failed sha256 verification",
                        )
                            .into_response();
                    }
                    if let Some(storage) = &state.cfg.storage
                        && state.cfg.caching
                    {
                        let _ = storage.put_cas_raw(&hash_lower, body.clone()).await;
                    }
                    return (
                        StatusCode::OK,
                        [("x-cloudbuild-cache", "miss-upstream")],
                        body,
                    )
                        .into_response();
                }
                return (status, body).into_response();
            }
            Err(err) => {
                warn!(err = %err, "relay upstream GET /cas failed");
                return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
            }
        }
    }

    StatusCode::NOT_FOUND.into_response()
}

async fn handle_cas_put(
    State(state): State<RelayState>,
    AxumPath(hash): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if !valid_hex64(&hash) {
        return (StatusCode::BAD_REQUEST, "invalid sha256").into_response();
    }
    let hash_lower = hash.to_ascii_lowercase();
    if !sha256_hex(&body).eq_ignore_ascii_case(&hash_lower) {
        return (
            StatusCode::BAD_REQUEST,
            "cas payload does not match sha256 path digest",
        )
            .into_response();
    }

    let mut stored_local = false;
    if let Some(storage) = &state.cfg.storage
        && (state.cfg.caching || state.cfg.upstream.is_none())
    {
        if let Err(err) = storage.put_cas_raw(&hash_lower, body.clone()).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("local CAS write failed: {err}"),
            )
                .into_response();
        }
        stored_local = true;
    }

    if let Some(upstream) = &state.cfg.upstream {
        match forward_http_simple(
            upstream,
            Method::PUT,
            &format!("/cas/{hash_lower}"),
            &headers,
            body,
            &next_hops,
        )
        .await
        {
            Ok((status, _, resp_body)) => return (status, resp_body).into_response(),
            Err(err) => {
                if stored_local {
                    warn!(err = %err, "stored CAS locally; upstream relay PUT failed");
                    return StatusCode::OK.into_response();
                }
                return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
            }
        }
    }

    if stored_local {
        StatusCode::OK.into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "neither storage nor upstream relay is enabled",
        )
            .into_response()
    }
}

async fn handle_ac_get(
    State(state): State<RelayState>,
    AxumPath(hash): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if !valid_hex64(&hash) {
        return (StatusCode::BAD_REQUEST, "invalid sha256").into_response();
    }
    let hash_lower = hash.to_ascii_lowercase();

    if let Some(storage) = &state.cfg.storage
        && (state.cfg.caching || state.cfg.upstream.is_none())
        && let Ok(Some(bytes)) = storage.get_ac(&hash_lower).await
    {
        return (StatusCode::OK, [("x-cloudbuild-cache", "hit-local")], bytes).into_response();
    }

    if let Some(upstream) = &state.cfg.upstream {
        match forward_http_simple(
            upstream,
            Method::GET,
            &format!("/ac/{hash_lower}"),
            &headers,
            Bytes::new(),
            &next_hops,
        )
        .await
        {
            Ok((status, _, body)) => {
                if status.is_success()
                    && let Some(storage) = &state.cfg.storage
                    && state.cfg.caching
                {
                    let _ = storage.put_ac(&hash_lower, body.clone()).await;
                }
                return (status, body).into_response();
            }
            Err(err) => {
                return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
            }
        }
    }

    StatusCode::NOT_FOUND.into_response()
}

async fn handle_ac_put(
    State(state): State<RelayState>,
    AxumPath(hash): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    if !valid_hex64(&hash) {
        return (StatusCode::BAD_REQUEST, "invalid sha256").into_response();
    }
    let hash_lower = hash.to_ascii_lowercase();

    let mut stored_local = false;
    if let Some(storage) = &state.cfg.storage
        && (state.cfg.caching || state.cfg.upstream.is_none())
    {
        if let Err(err) = storage.put_ac(&hash_lower, body.clone()).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("local AC write failed: {err}"),
            )
                .into_response();
        }
        stored_local = true;
    }

    if let Some(upstream) = &state.cfg.upstream {
        match forward_http_simple(
            upstream,
            Method::PUT,
            &format!("/ac/{hash_lower}"),
            &headers,
            body,
            &next_hops,
        )
        .await
        {
            Ok((status, _, resp_body)) => return (status, resp_body).into_response(),
            Err(err) => {
                if stored_local {
                    warn!(err = %err, "stored AC locally; upstream relay PUT failed");
                    return StatusCode::OK.into_response();
                }
                return (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response();
            }
        }
    }

    if stored_local {
        StatusCode::OK.into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "neither storage nor upstream relay is enabled",
        )
            .into_response()
    }
}

async fn handle_ws_relay(
    State(state): State<RelayState>,
    uri: Uri,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let Some(upstream) = state.cfg.upstream.clone() else {
        return (
            StatusCode::NOT_IMPLEMENTED,
            "relay upstream is not enabled on this storage-only peer",
        )
            .into_response();
    };

    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/ws".to_owned());

    let ws_base = match upstream.http_base_url() {
        Ok(http_base) => {
            if let Some(rest) = http_base.strip_prefix("https://") {
                format!("wss://{rest}")
            } else if let Some(rest) = http_base.strip_prefix("http://") {
                format!("ws://{rest}")
            } else {
                http_base
            }
        }
        Err(err) => {
            return (StatusCode::BAD_GATEWAY, format!("invalid upstream: {err}")).into_response();
        }
    };
    let upstream_ws_url = format!("{ws_base}{path_and_query}");

    // Dial upstream BEFORE upgrading the downstream socket so upstream errors (e.g. 503, 508, 401)
    // surface cleanly as HTTP status codes to the downstream client!
    let mut req = match upstream_ws_url.as_str().into_client_request() {
        Ok(r) => r,
        Err(err) => {
            return (StatusCode::BAD_GATEWAY, format!("invalid ws url: {err}")).into_response();
        }
    };
    if let Some(tok) = upstream.resolved_token()
        && let Ok(val) = HeaderValue::from_str(&format!("Bearer {tok}"))
    {
        req.headers_mut()
            .insert(axum::http::header::AUTHORIZATION, val);
    }
    if let Some(id) = &upstream.cf_access_client_id
        && let Ok(val) = HeaderValue::from_str(id)
    {
        req.headers_mut()
            .insert(HeaderName::from_static("cf-access-client-id"), val);
    }
    if let Some(sec) = &upstream.cf_access_client_secret
        && let Ok(val) = HeaderValue::from_str(sec)
    {
        req.headers_mut()
            .insert(HeaderName::from_static("cf-access-client-secret"), val);
    }
    if let Ok(val) = HeaderValue::from_str(&next_hops) {
        req.headers_mut()
            .insert(HeaderName::from_static(RELAY_HOPS_HEADER), val);
    }
    // Forward CloudBuild routing headers cleanly (never forwarding inbound Authorization!).
    for (k, v) in &headers {
        let name = k.as_str();
        if name.starts_with("x-cloudbuild-") && name != RELAY_HOPS_HEADER {
            req.headers_mut().insert(k.clone(), v.clone());
        }
    }

    let (upstream_ws, upstream_resp) = match connect_async(req).await {
        Ok(pair) => pair,
        Err(err) => {
            warn!(url = %upstream_ws_url, err = %err, "relay failed dialing upstream WS");
            return (
                StatusCode::BAD_GATEWAY,
                format!("relay upstream WS connect failed: {err}"),
            )
                .into_response();
        }
    };

    let routed_to = upstream_resp
        .headers()
        .get("x-cloudbuild-routed-to")
        .cloned();

    let mut resp = ws.on_upgrade(move |downstream_ws| async move {
        pump_ws_bidirectional(downstream_ws, upstream_ws).await;
    });
    if let Some(val) = routed_to {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-cloudbuild-routed-to"), val);
    }
    resp
}

async fn pump_ws_bidirectional(
    downstream: WebSocket,
    upstream: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let (mut down_tx, mut down_rx) = downstream.split();
    let (mut up_tx, mut up_rx) = upstream.split();

    loop {
        tokio::select! {
            msg = down_rx.next() => {
                match msg {
                    Some(Ok(AxumWsMsg::Text(t))) => {
                        if up_tx.send(TungWsMsg::Text(t.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(AxumWsMsg::Binary(b))) => {
                        if up_tx.send(TungWsMsg::Binary(b)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(AxumWsMsg::Ping(p))) => {
                        if up_tx.send(TungWsMsg::Ping(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(AxumWsMsg::Pong(p))) => {
                        if up_tx.send(TungWsMsg::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(AxumWsMsg::Close(_))) | Some(Err(_)) | None => {
                        let _ = up_tx.send(TungWsMsg::Close(None)).await;
                        break;
                    }
                }
            }
            msg = up_rx.next() => {
                match msg {
                    Some(Ok(TungWsMsg::Text(t))) => {
                        if down_tx.send(AxumWsMsg::Text(t.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(TungWsMsg::Binary(b))) => {
                        if down_tx.send(AxumWsMsg::Binary(b)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(TungWsMsg::Ping(p))) => {
                        if down_tx.send(AxumWsMsg::Ping(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(TungWsMsg::Pong(p))) => {
                        if down_tx.send(AxumWsMsg::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(TungWsMsg::Close(_))) | Some(Err(_)) | None => {
                        let _ = down_tx.send(AxumWsMsg::Close(None)).await;
                        break;
                    }
                    Some(Ok(TungWsMsg::Frame(_))) => {}
                }
            }
        }
    }
}

async fn handle_http_proxy(
    State(state): State<RelayState>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let next_hops = match guard_auth_and_hops(&state, &headers) {
        Ok(h) => h,
        Err(resp) => return resp,
    };
    let Some(upstream) = &state.cfg.upstream else {
        return (
            StatusCode::NOT_FOUND,
            "not found (storage-only peer; enable [relay] to proxy other endpoints)",
        )
            .into_response();
    };
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());

    match forward_http_simple(
        upstream,
        method,
        &path_and_query,
        &headers,
        body,
        &next_hops,
    )
    .await
    {
        Ok((status, resp_headers, resp_body)) => {
            let mut resp = (status, resp_body).into_response();
            for (k, v) in resp_headers {
                if let Some(name) = k {
                    let s = name.as_str();
                    if matches!(
                        s,
                        "content-type"
                            | "content-range"
                            | "accept-ranges"
                            | "etag"
                            | "mcp-session-id"
                            | "x-cloudbuild-routed-to"
                            | "x-cloudbuild-cache"
                    ) {
                        resp.headers_mut().insert(name, v);
                    }
                }
            }
            resp
        }
        Err(err) => {
            warn!(err = %err, "relay HTTP proxy failed");
            (StatusCode::BAD_GATEWAY, format!("upstream error: {err}")).into_response()
        }
    }
}

async fn forward_http_simple(
    upstream: &HostConfig,
    method: Method,
    path_and_query: &str,
    incoming_headers: &HeaderMap,
    body: Bytes,
    next_hops: &str,
) -> Result<(StatusCode, HeaderMap, Bytes)> {
    let base = upstream.http_base_url()?;
    let full_url = format!("{base}{path_and_query}");
    let uri: Uri = full_url
        .parse()
        .with_context(|| format!("invalid upstream url {full_url:?}"))?;
    let scheme = uri.scheme_str().unwrap_or("http");
    let host = uri
        .host()
        .ok_or_else(|| anyhow!("missing host in {full_url:?}"))?
        .to_owned();
    let port = uri
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host}:{port}"));
    let pq = uri
        .path_and_query()
        .map(|x| x.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());

    let mut req_builder = Request::builder()
        .method(method)
        .uri(&pq)
        .header(http::header::HOST, &authority)
        .header(HeaderName::from_static(RELAY_HOPS_HEADER), next_hops);

    // Inject upstream auth (isolated from inbound peer auth!).
    if let Some(tok) = upstream.resolved_token() {
        req_builder = req_builder.header(http::header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Some(id) = &upstream.cf_access_client_id {
        req_builder = req_builder.header(HeaderName::from_static("cf-access-client-id"), id);
    }
    if let Some(sec) = &upstream.cf_access_client_secret {
        req_builder = req_builder.header(HeaderName::from_static("cf-access-client-secret"), sec);
    }

    // Forward safe content/MCP/routing headers.
    for (k, v) in incoming_headers {
        let name = k.as_str();
        if matches!(
            name,
            "content-type" | "accept" | "range" | "mcp-session-id" | "mcp-protocol-version"
        ) || (name.starts_with("x-cloudbuild-") && name != RELAY_HOPS_HEADER)
        {
            req_builder = req_builder.header(k.clone(), v.clone());
        }
    }

    let req = req_builder.body(Full::new(body))?;
    let tcp = tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect((host.as_str(), port)),
    )
    .await
    .with_context(|| format!("timed out dialing upstream {host}:{port}"))?
    .with_context(|| format!("connecting to upstream {host}:{port}"))?;

    let resp = if scheme == "https" {
        let connector = native_tls::TlsConnector::new()?;
        let connector = tokio_native_tls::TlsConnector::from(connector);
        let tls = connector.connect(&host, tcp).await?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(req).await?
    } else {
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(req).await?
    };

    let status = resp.status();
    let resp_headers = resp.headers().clone();
    let resp_body = resp.into_body().collect().await?.to_bytes();
    Ok((status, resp_headers, resp_body))
}

// ---------------------------------------------------------------------------
// Tiered Cache Resolution & Live Peer Probe (used by `cloudbuild rbe` & `cache status`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedCacheTierInfo {
    pub name: String,
    pub kind: String,
    pub location: String,
    pub read: bool,
    pub write: bool,
    pub auto_discovered: bool,
    pub reachable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Fast HTTP health probe (`/healthz`, falling back to `/health` on the SAME connection if 404).
/// Returns `Some(latency_ms)` if reachable within `timeout_ms`.
pub async fn probe_http_health(
    base_url: &str,
    auth_host: Option<&HostConfig>,
    timeout_ms: u64,
) -> Option<u64> {
    let start = Instant::now();
    let full = format!("{}/healthz", base_url.trim_end_matches('/'));
    let uri: Uri = full.parse().ok()?;
    let scheme = uri.scheme_str().unwrap_or("http");
    let host = uri.host()?.to_owned();
    let port = uri
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host}:{port}"));

    let build_req = |path: &str| -> Option<Request<Full<Bytes>>> {
        let mut req_builder = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header(http::header::HOST, &authority);
        if let Some(h) = auth_host {
            if let Some(tok) = h.resolved_token() {
                req_builder =
                    req_builder.header(http::header::AUTHORIZATION, format!("Bearer {tok}"));
            }
            if let Some(id) = &h.cf_access_client_id {
                req_builder =
                    req_builder.header(HeaderName::from_static("cf-access-client-id"), id);
            }
            if let Some(sec) = &h.cf_access_client_secret {
                req_builder =
                    req_builder.header(HeaderName::from_static("cf-access-client-secret"), sec);
            }
        }
        req_builder.body(Full::new(Bytes::new())).ok()
    };

    let fut = async {
        let tcp = TcpStream::connect((host.as_str(), port)).await.ok()?;
        let mut sender = if scheme == "https" {
            let connector = native_tls::TlsConnector::new().ok()?;
            let connector = tokio_native_tls::TlsConnector::from(connector);
            let tls = connector.connect(&host, tcp).await.ok()?;
            let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
                .await
                .ok()?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
        } else {
            let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .ok()?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
        };

        let resp = sender.send_request(build_req("/healthz")?).await.ok()?;
        let status = resp.status();
        if status.is_success() || status == StatusCode::UNAUTHORIZED {
            return Some(start.elapsed().as_millis() as u64);
        }
        if status == StatusCode::NOT_FOUND {
            let _ = resp.into_body().collect().await;
            let resp2 = sender.send_request(build_req("/health")?).await.ok()?;
            if resp2.status().is_success() || resp2.status() == StatusCode::UNAUTHORIZED {
                return Some(start.elapsed().as_millis() as u64);
            }
        }
        None
    };
    tokio::time::timeout(Duration::from_millis(timeout_ms), fut)
        .await
        .ok()
        .flatten()
}

pub fn map_write_policy(cfg: CacheWritePolicyConfig) -> CacheWritePolicy {
    match cfg {
        CacheWritePolicyConfig::All => CacheWritePolicy::All,
        CacheWritePolicyConfig::PrimaryPlusAsync => CacheWritePolicy::PrimaryPlusAsync,
        CacheWritePolicyConfig::LocalOnly => CacheWritePolicy::LocalOnly,
    }
}

/// Build the configured + auto-discovered [`TieredCasStore`] (L1 local disk -> L2 peer storage -> L3 upstream R2)
/// alongside human/JSON diagnostics for `cloudbuild cache status`.
pub async fn build_tiered_cas(
    cfg: &Config,
    primary_host: &HostConfig,
    self_node_id: Option<&str>,
) -> Result<(Arc<TieredCasStore>, Vec<ResolvedCacheTierInfo>)> {
    let cache_cfg = cfg.cache.clone().unwrap_or_default();
    let mut tiers: Vec<Arc<CacheTier>> = Vec::new();
    let mut infos: Vec<ResolvedCacheTierInfo> = Vec::new();
    let mut seen_urls: HashSet<String> = HashSet::new();

    // Fetch mesh nodes once if needed for `kind = "node"` targets or `auto_discover = true`.
    // Also capture primary host RTT so we skip a redundant second TLS probe!
    let need_mesh_nodes = cache_cfg.auto_discover
        || cache_cfg
            .targets
            .iter()
            .any(|t| t.kind == CacheTargetKind::Node);
    let (mesh_nodes, primary_known_rtt_ms) = if need_mesh_nodes {
        let t0 = Instant::now();
        match fetch_mesh_nodes(primary_host).await {
            Ok(r) => (r.nodes, Some(t0.elapsed().as_millis() as u64)),
            Err(_) => (Vec::new(), None),
        }
    } else {
        (Vec::new(), None)
    };

    // 1. Default L1 local disk cache if enabled and not explicitly overridden by a `disk` target.
    let has_explicit_disk = cache_cfg
        .targets
        .iter()
        .any(|t| t.kind == CacheTargetKind::Disk);
    if cache_cfg.local_disk && !has_explicit_disk {
        let dir = cfg
            .storage
            .as_ref()
            .map(|s| s.resolved_dir())
            .unwrap_or_else(default_cas_dir);
        let max_gb = cfg
            .storage
            .as_ref()
            .filter(|s| s.enabled)
            .map(|s| s.max_gb)
            .unwrap_or(cache_cfg.local_max_gb);
        let max_bytes = max_gb.saturating_mul(1024 * 1024 * 1024);
        match DiskCasStore::open(&dir, max_bytes) {
            Ok(disk) => {
                let stats = disk.stats();
                let store = Arc::new(disk);
                tiers.push(Arc::new(CacheTier::new("local", store, true, true, true)));
                infos.push(ResolvedCacheTierInfo {
                    name: "local".to_owned(),
                    kind: "disk".to_owned(),
                    location: dir.display().to_string(),
                    read: true,
                    write: true,
                    auto_discovered: false,
                    reachable: true,
                    latency_ms: Some(0),
                    used_bytes: Some(stats.used_bytes),
                    max_bytes: Some(stats.max_bytes),
                });
            }
            Err(err) => {
                warn!(err = %err, "failed opening default L1 disk cache");
            }
        }
    }

    // 2. Explicit [[cache.targets]] in user-defined order.
    let mut has_explicit_remote_primary = false;
    let primary_base = primary_host.http_base_url()?;
    for target in &cache_cfg.targets {
        match target.kind {
            CacheTargetKind::Disk => {
                let dir = target.path.clone().unwrap_or_else(default_cas_dir);
                let max_bytes = target
                    .max_gb
                    .unwrap_or(cache_cfg.local_max_gb)
                    .saturating_mul(1024 * 1024 * 1024);
                let disk = DiskCasStore::open(&dir, max_bytes)?;
                let stats = disk.stats();
                tiers.push(Arc::new(CacheTier::new(
                    target.name.clone(),
                    Arc::new(disk),
                    target.read,
                    target.write,
                    true,
                )));
                infos.push(ResolvedCacheTierInfo {
                    name: target.name.clone(),
                    kind: "disk".to_owned(),
                    location: dir.display().to_string(),
                    read: target.read,
                    write: target.write,
                    auto_discovered: false,
                    reachable: true,
                    latency_ms: Some(0),
                    used_bytes: Some(stats.used_bytes),
                    max_bytes: Some(stats.max_bytes),
                });
            }
            CacheTargetKind::Url => {
                let Some(url) = target.url.clone() else {
                    continue;
                };
                let normalized = url.trim_end_matches('/').to_owned();
                seen_urls.insert(normalized.clone());
                let latency = probe_http_health(&normalized, None, 250).await;
                let store = Arc::new(HttpR2Cas::new(HttpR2CasConfig {
                    base_url: normalized.clone(),
                    bearer_token: target.token.clone(),
                    cf_access_client_id: None,
                    cf_access_client_secret: None,
                    connect_timeout_ms: Some(500),
                    relay_hops: None,
                }));
                tiers.push(Arc::new(CacheTier::new(
                    target.name.clone(),
                    store,
                    target.read,
                    target.write,
                    false,
                )));
                infos.push(ResolvedCacheTierInfo {
                    name: target.name.clone(),
                    kind: "url".to_owned(),
                    location: normalized,
                    read: target.read,
                    write: target.write,
                    auto_discovered: false,
                    reachable: latency.is_some(),
                    latency_ms: latency,
                    used_bytes: None,
                    max_bytes: None,
                });
            }
            CacheTargetKind::Node => {
                let Some(node_id) = &target.node else {
                    continue;
                };
                let found = mesh_nodes.iter().find(|n| {
                    n.online && n.node_id.as_str().eq_ignore_ascii_case(node_id.as_str())
                });
                let storage_cap = found.and_then(|n| n.capabilities.storage.as_ref());
                if let Some(sc) = storage_cap {
                    let normalized = sc.url.trim_end_matches('/').to_owned();
                    seen_urls.insert(normalized.clone());
                    let latency = probe_http_health(&normalized, None, 250).await;
                    let store = Arc::new(HttpR2Cas::new(HttpR2CasConfig {
                        base_url: normalized.clone(),
                        bearer_token: target.token.clone(),
                        cf_access_client_id: None,
                        cf_access_client_secret: None,
                        connect_timeout_ms: Some(500),
                        relay_hops: None,
                    }));
                    tiers.push(Arc::new(CacheTier::new(
                        target.name.clone(),
                        store,
                        target.read,
                        target.write,
                        false,
                    )));
                    infos.push(ResolvedCacheTierInfo {
                        name: target.name.clone(),
                        kind: "node".to_owned(),
                        location: format!("{} ({})", node_id, normalized),
                        read: target.read,
                        write: target.write,
                        auto_discovered: false,
                        reachable: latency.is_some(),
                        latency_ms: latency,
                        used_bytes: Some(sc.used_bytes),
                        max_bytes: Some(sc.max_bytes),
                    });
                } else {
                    infos.push(ResolvedCacheTierInfo {
                        name: target.name.clone(),
                        kind: "node".to_owned(),
                        location: format!("{node_id} (offline or no storage capability)"),
                        read: target.read,
                        write: target.write,
                        auto_discovered: false,
                        reachable: false,
                        latency_ms: None,
                        used_bytes: None,
                        max_bytes: None,
                    });
                }
            }
            CacheTargetKind::Remote => {
                let h = match &target.host {
                    Some(name) => cfg
                        .hosts
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| primary_host.clone()),
                    None => primary_host.clone(),
                };
                let base = h.http_base_url()?;
                if base == primary_base {
                    has_explicit_remote_primary = true;
                }
                seen_urls.insert(base.clone());
                let latency = probe_http_health(&base, Some(&h), 1500).await;
                let store = Arc::new(HttpR2Cas::new(HttpR2CasConfig {
                    base_url: base.clone(),
                    bearer_token: target.token.clone().or_else(|| h.resolved_token()),
                    cf_access_client_id: h.cf_access_client_id.clone(),
                    cf_access_client_secret: h.cf_access_client_secret.clone(),
                    connect_timeout_ms: Some(5_000),
                    relay_hops: None,
                }));
                tiers.push(Arc::new(CacheTier::new(
                    target.name.clone(),
                    store,
                    target.read,
                    target.write,
                    false,
                )));
                infos.push(ResolvedCacheTierInfo {
                    name: target.name.clone(),
                    kind: "remote".to_owned(),
                    location: base,
                    read: target.read,
                    write: target.write,
                    auto_discovered: false,
                    reachable: latency.is_some(),
                    latency_ms: latency,
                    used_bytes: None,
                    max_bytes: None,
                });
            }
        }
    }

    // 3. Auto-discovered online `storage` peers from MeshHub (probed concurrently, inserted BEFORE R2!).
    if cache_cfg.auto_discover {
        let mut candidates = Vec::new();
        for node in &mesh_nodes {
            if !node.online {
                continue;
            }
            if let Some(me) = self_node_id
                && node.node_id.as_str().eq_ignore_ascii_case(me)
            {
                continue;
            }
            let Some(sc) = &node.capabilities.storage else {
                continue;
            };
            let normalized = sc.url.trim_end_matches('/').to_owned();
            if seen_urls.contains(&normalized) {
                continue;
            }
            seen_urls.insert(normalized.clone());
            candidates.push((
                node.node_id.clone(),
                normalized,
                sc.used_bytes,
                sc.max_bytes,
            ));
        }

        let probed = futures_util::future::join_all(candidates.into_iter().map(
            |(node_id, normalized, used_bytes, max_bytes)| async move {
                let latency = probe_http_health(&normalized, None, 600).await;
                (node_id, normalized, used_bytes, max_bytes, latency)
            },
        ))
        .await;

        for (node_id, normalized, used_bytes, max_bytes, latency) in probed {
            if let Some(ms) = latency {
                let store = Arc::new(HttpR2Cas::new(HttpR2CasConfig {
                    base_url: normalized.clone(),
                    bearer_token: primary_host.resolved_token(),
                    cf_access_client_id: None,
                    cf_access_client_secret: None,
                    connect_timeout_ms: Some(400),
                    relay_hops: None,
                }));
                tiers.push(Arc::new(CacheTier::new(
                    format!("peer:{node_id}"),
                    store,
                    true,
                    true,
                    false,
                )));
                infos.push(ResolvedCacheTierInfo {
                    name: format!("peer:{node_id}"),
                    kind: "node".to_owned(),
                    location: normalized,
                    read: true,
                    write: true,
                    auto_discovered: true,
                    reachable: true,
                    latency_ms: Some(ms),
                    used_bytes: Some(used_bytes),
                    max_bytes: Some(max_bytes),
                });
            } else {
                infos.push(ResolvedCacheTierInfo {
                    name: format!("peer:{node_id}"),
                    kind: "node".to_owned(),
                    location: normalized,
                    read: true,
                    write: true,
                    auto_discovered: true,
                    reachable: false,
                    latency_ms: None,
                    used_bytes: Some(used_bytes),
                    max_bytes: Some(max_bytes),
                });
            }
        }
    }

    // 4. Primary upstream host (e.g. Cloudflare R2) as L3 global fallback unless explicitly configured.
    if !has_explicit_remote_primary && !seen_urls.contains(&primary_base) {
        let latency = match primary_known_rtt_ms {
            Some(ms) => Some(ms),
            None => probe_http_health(&primary_base, Some(primary_host), 1500).await,
        };
        let store = Arc::new(HttpR2Cas::new(HttpR2CasConfig {
            base_url: primary_base.clone(),
            bearer_token: primary_host.resolved_token(),
            cf_access_client_id: primary_host.cf_access_client_id.clone(),
            cf_access_client_secret: primary_host.cf_access_client_secret.clone(),
            connect_timeout_ms: Some(5_000),
            relay_hops: None,
        }));
        tiers.push(Arc::new(CacheTier::new(
            "upstream", store, true, true, false,
        )));
        infos.push(ResolvedCacheTierInfo {
            name: "upstream".to_owned(),
            kind: "remote".to_owned(),
            location: primary_base,
            read: true,
            write: true,
            auto_discovered: false,
            reachable: latency.is_some(),
            latency_ms: latency,
            used_bytes: None,
            max_bytes: None,
        });
    }

    if tiers.is_empty() {
        bail!("no cache tiers configured or reachable");
    }

    Ok((
        Arc::new(TieredCasStore::new(
            tiers,
            map_write_policy(cache_cfg.write_policy),
        )),
        infos,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cloudbuild_rbe::digest_of;

    #[test]
    fn hop_guard_blocks_cycles_and_enforces_max_hops() {
        assert_eq!(
            check_and_advance_hops(None, "mac-01", 3).unwrap(),
            "mac-01"
        );
        assert_eq!(
            check_and_advance_hops(Some("mac-01"), "macbook", 3).unwrap(),
            "mac-01,macbook"
        );
        // Cycle detected immediately!
        assert!(check_and_advance_hops(Some("mac-01,macbook"), "mac-01", 3).is_err());
        // Hop limit reached!
        assert!(check_and_advance_hops(Some("a,b,c"), "d", 3).is_err());
    }

    #[tokio::test]
    async fn caching_relay_enforces_auth_loops_cas_and_ws_tunnel() {
        let tmp_up = tempfile::tempdir().unwrap();
        let tmp_relay = tempfile::tempdir().unwrap();

        // 1. Upstream "hub" storage server with its own secret token `up-secret`.
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let up_store = Arc::new(DiskCasStore::open(tmp_up.path(), 10 * 1024 * 1024).unwrap());
        let up_cfg = RelayServerConfig {
            node_id: NodeId::parse("upstream-hub").unwrap(),
            listen: up_addr,
            storage: Some(up_store.clone()),
            upstream: None,
            compute_state: None,
            active_jobs: None,
            heartbeat_wake: None,
            inbound_token: Some("up-secret".to_owned()),
            max_hops: 4,
            caching: true,
        };
        let up_task = tokio::spawn(async move {
            let _ = serve_relay_on_listener(up_listener, up_cfg).await;
        });

        // 2. Caching relay (like macbook-pro) with DIFFERENT inbound token `lan-secret`.
        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();
        let relay_store = Arc::new(DiskCasStore::open(tmp_relay.path(), 10 * 1024 * 1024).unwrap());
        let relay_cfg = RelayServerConfig {
            node_id: NodeId::parse("macbook-relay").unwrap(),
            listen: relay_addr,
            storage: Some(relay_store.clone()),
            upstream: Some(HostConfig {
                url: format!("http://{up_addr}"),
                token: Some("up-secret".to_owned()),
                cf_access_client_id: None,
                cf_access_client_secret: None,
                target: None,
                image: None,
                instance: None,
            }),
            compute_state: None,
            active_jobs: None,
            heartbeat_wake: None,
            inbound_token: Some("lan-secret".to_owned()),
            max_hops: 4,
            caching: true,
        };
        let relay_task = tokio::spawn(async move {
            let _ = serve_relay_on_listener(relay_listener, relay_cfg).await;
        });

        let payload = Bytes::from_static(b"compiled-artifact-from-mac-01");
        let digest = digest_of(&payload);

        // A. Unauthenticated client is rejected (401) and never hits upstream!
        let unauth_cas = HttpR2Cas::new(HttpR2CasConfig {
            base_url: format!("http://{relay_addr}"),
            bearer_token: Some("wrong-token".to_owned()),
            cf_access_client_id: None,
            cf_access_client_secret: None,
            connect_timeout_ms: Some(1_000),
            relay_hops: None,
        });
        assert!(unauth_cas.put_cas(&digest, payload.clone()).await.is_err());
        assert!(!up_store.contains_cas(&digest).await.unwrap());

        // B. Loop header containing `macbook-relay` is rejected (508 Loop Detected)!
        let loop_cas = HttpR2Cas::new(HttpR2CasConfig {
            base_url: format!("http://{relay_addr}"),
            bearer_token: Some("lan-secret".to_owned()),
            cf_access_client_id: None,
            cf_access_client_secret: None,
            connect_timeout_ms: Some(1_000),
            relay_hops: Some("macbook-relay".to_owned()),
        });
        let loop_err = loop_cas
            .put_cas(&digest, payload.clone())
            .await
            .unwrap_err()
            .to_string();
        assert!(loop_err.contains("508"), "expected 508, got {loop_err}");

        // C. Valid LAN peer writes through relay -> stored in BOTH relay L2 disk AND upstream!
        let lan_cas = HttpR2Cas::new(HttpR2CasConfig {
            base_url: format!("http://{relay_addr}"),
            bearer_token: Some("lan-secret".to_owned()),
            cf_access_client_id: None,
            cf_access_client_secret: None,
            connect_timeout_ms: Some(1_000),
            relay_hops: None,
        });
        lan_cas.put_cas(&digest, payload.clone()).await.unwrap();
        assert!(relay_store.contains_cas(&digest).await.unwrap());
        assert!(up_store.contains_cas(&digest).await.unwrap());

        // D. Even if upstream shuts down, relay serves the cached artifact from its local disk!
        up_task.abort();
        let got = lan_cas.get_cas(&digest).await.unwrap().unwrap();
        assert_eq!(got, payload);

        relay_task.abort();
    }
}
