use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Json};
use axum::routing::get;
use cloudbuild_protocol::{
    ArtifactGetParams, ArtifactGetResult, ArtifactMeta, BinaryFrame, BlobFetchPacksParams,
    BlobFetchPacksResult, BlobPutParams, BlobPutResult, ColorMode, ContentHash, DEFAULT_CHUNK_SIZE,
    DigestFunction, ExecCancelParams, ExecOutputParams, ExecPhase, ExecRunParams, ExecRunResult,
    ExecStateParams, FrameKind, HostInfoResult, JsonRpcError, JsonRpcMessage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, ManifestEntryKind, OutputStream, PROTOCOL_VERSION, RelPath,
    RequestId, RunnerKind, WorkspaceApplyParams, WorkspaceApplyResult, WorkspaceDiffParams,
    WorkspaceDiffResult, WorkspaceId, error_codes, methods,
};
use cloudbuild_sync::{BlobWriter, CasError, CasStore, apply_manifest, hash_file};
use futures_util::{SinkExt, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, watch};
use tracing::{debug, info, warn};

static BUILD_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct ServeOptions {
    pub listen: SocketAddr,
    pub state_dir: PathBuf,
    pub token: Option<String>,
    pub allow_unauthenticated: bool,
    pub docker_image: Option<String>,
    pub cloudflare_mode: bool,
}

#[derive(Debug, Clone, Default)]
pub struct JobResourceLimits {
    pub max_cores: Option<u32>,
    pub max_memory_mb: Option<u64>,
    pub low_priority: bool,
}

pub struct ServerState {
    cas: CasStore,
    sha256_cas_dir: PathBuf,
    ac_dir: PathBuf,
    workspaces_dir: PathBuf,
    token: Option<String>,
    allow_unauthenticated: bool,
    docker_image: Option<String>,
    resource_limits: JobResourceLimits,
    workspace_locks: Mutex<HashMap<WorkspaceId, Arc<Mutex<()>>>>,
    host_info: HostInfoResult,
}

impl ServerState {
    pub fn open_for_agent(state_dir: &Path, docker_image: Option<String>) -> Result<Arc<Self>> {
        Self::open_for_agent_with_limits(state_dir, docker_image, JobResourceLimits::default())
    }

    pub fn open_for_agent_with_limits(
        state_dir: &Path,
        docker_image: Option<String>,
        limits: JobResourceLimits,
    ) -> Result<Arc<Self>> {
        let opts = ServeOptions {
            listen: SocketAddr::from(([127, 0, 0, 1], 0)),
            state_dir: state_dir.to_path_buf(),
            token: None,
            allow_unauthenticated: true,
            docker_image,
            cloudflare_mode: false,
        };
        Self::new_with_limits(opts, limits)
    }

    fn new(opts: ServeOptions) -> Result<Arc<Self>> {
        Self::new_with_limits(opts, JobResourceLimits::default())
    }

    fn new_with_limits(opts: ServeOptions, resource_limits: JobResourceLimits) -> Result<Arc<Self>> {
        fs::create_dir_all(&opts.state_dir)
            .with_context(|| format!("creating state dir {}", opts.state_dir.display()))?;
        let cas = CasStore::open(&opts.state_dir)?;
        let sha256_cas_dir = opts.state_dir.join("sha256-cas");
        let ac_dir = opts.state_dir.join("ac");
        let workspaces_dir = opts.state_dir.join("workspaces");
        fs::create_dir_all(&sha256_cas_dir)?;
        fs::create_dir_all(&ac_dir)?;
        fs::create_dir_all(&workspaces_dir)?;

        let host_info = detect_host_info(&opts);
        Ok(Arc::new(Self {
            cas,
            sha256_cas_dir,
            ac_dir,
            workspaces_dir,
            token: opts.token,
            allow_unauthenticated: opts.allow_unauthenticated,
            docker_image: opts.docker_image,
            resource_limits,
            workspace_locks: Mutex::new(HashMap::new()),
            host_info,
        }))
    }

    /// List workspace IDs currently materialized on disk (for mesh cache-affinity routing).
    pub fn warm_workspaces(&self) -> Vec<WorkspaceId> {
        let mut out = Vec::new();
        if let Ok(entries) = fs::read_dir(&self.workspaces_dir) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && let Ok(id) = WorkspaceId::parse(name)
                {
                    out.push(id);
                }
            }
        }
        out.sort();
        out
    }

    /// Verify BLAKE3 hash and store a blob directly in this server's CAS (used by LAN bulk sync).
    pub fn put_verified_blob(&self, expected: ContentHash, bytes: &[u8]) -> Result<()> {
        self.cas
            .put_bytes(expected, bytes)
            .map_err(|e| anyhow::anyhow!("CAS verification failed for {expected}: {e}"))
    }

    /// Root directory where materialized remote workspaces live (`<state_dir>/workspaces`).
    pub fn workspaces_dir(&self) -> &Path {
        &self.workspaces_dir
    }

    pub fn workspace_dir(&self, id: &WorkspaceId) -> PathBuf {
        self.workspaces_dir.join(id.as_str())
    }

    pub fn workspace_src_dir(&self, id: &WorkspaceId) -> PathBuf {
        self.workspace_dir(id).join("src")
    }

    fn workspace_target_dir(&self, id: &WorkspaceId) -> PathBuf {
        self.workspace_dir(id).join("target")
    }

    async fn workspace_lock(&self, id: &WorkspaceId) -> Arc<Mutex<()>> {
        let mut guard = self.workspace_locks.lock().await;
        guard
            .entry(id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

pub struct RunningServer {
    pub addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<Result<()>>,
}

impl RunningServer {
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.shutdown.send(true);
        self.handle.await?
    }
}

pub async fn start_server(opts: ServeOptions) -> Result<RunningServer> {
    if opts.token.is_none() && !opts.allow_unauthenticated {
        anyhow::bail!(
            "refusing to start without --token (pass --allow-unauthenticated only on trusted loopback/container networks)"
        );
    }

    let listen = opts.listen;
    let state = ServerState::new(opts)?;

    // Supports both:
    // - WebSocket + JSON-RPC 2.0 streaming builds at `/ws`
    // - Standard Bazel HTTP Remote Cache API at `/cas/{hash}` and `/ac/{hash}`
    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/ws", get(ws_handler))
        .route("/cas/{hash}", get(bazel_cas_get).put(bazel_cas_put))
        .route("/ac/{hash}", get(bazel_ac_get).put(bazel_ac_put))
        .with_state(state);

    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding to {}", listen))?;
    let addr = listener.local_addr()?;
    info!(%addr, "cloudbuild server listening");

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.changed().await;
            })
            .await?;
        Ok(())
    });

    Ok(RunningServer {
        addr,
        shutdown: shutdown_tx,
        handle,
    })
}

pub async fn serve_forever(opts: ServeOptions) -> Result<()> {
    let running = start_server(opts).await?;
    eprintln!("cloudbuild server listening on ws://{}/ws", running.addr);
    tokio::signal::ctrl_c().await?;
    eprintln!("shutting down cloudbuild server...");
    running.shutdown().await
}

async fn health_handler(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    Json(serde_json::json!({
        "ok": true,
        "protocol_version": PROTOCOL_VERSION,
        "target_triple": state.host_info.target_triple,
        "runner": state.host_info.runner,
        "digest_functions": state.host_info.digest_functions,
    }))
}

async fn ws_handler(
    State(state): State<Arc<ServerState>>,
    ws: WebSocketUpgrade,
    req: Request,
) -> impl IntoResponse {
    if !authorize_headers(&state, req.headers()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.on_upgrade(move |socket| handle_socket(socket, state))
        .into_response()
}

// --- Bazel HTTP Remote Cache endpoints (`/cas/{sha256}` & `/ac/{sha256}`) ---

async fn bazel_cas_get(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
) -> impl IntoResponse {
    if !authorize_headers(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(parsed) = ContentHash::from_hex(&hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let path = state
        .sha256_cas_dir
        .join(parsed.prefix_hex())
        .join(parsed.to_hex());
    match tokio::fs::read(&path).await {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn bazel_cas_put(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !authorize_headers(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(expected) = ContentHash::from_hex(&hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let digest: [u8; 32] = Sha256::digest(&body).into();
    let actual = ContentHash::from_bytes(digest);
    if actual != expected {
        return (
            StatusCode::BAD_REQUEST,
            format!("sha256 mismatch: expected {expected}, got {actual}"),
        )
            .into_response();
    }
    let dir = state.sha256_cas_dir.join(expected.prefix_hex());
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let final_path = dir.join(expected.to_hex());
    let tmp_path = dir.join(format!("{}.tmp", expected.to_hex()));
    if tokio::fs::write(&tmp_path, &body).await.is_err()
        || tokio::fs::rename(&tmp_path, &final_path).await.is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::OK.into_response()
}

async fn bazel_ac_get(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
) -> impl IntoResponse {
    if !authorize_headers(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(parsed) = ContentHash::from_hex(&hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let path = state.ac_dir.join(parsed.prefix_hex()).join(parsed.to_hex());
    match tokio::fs::read(&path).await {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn bazel_ac_put(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !authorize_headers(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(parsed) = ContentHash::from_hex(&hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let dir = state.ac_dir.join(parsed.prefix_hex());
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let final_path = dir.join(parsed.to_hex());
    let tmp_path = dir.join(format!("{}.tmp", parsed.to_hex()));
    if tokio::fs::write(&tmp_path, &body).await.is_err()
        || tokio::fs::rename(&tmp_path, &final_path).await.is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::OK.into_response()
}

fn authorize_headers(state: &ServerState, headers: &HeaderMap) -> bool {
    if state.allow_unauthenticated {
        return true;
    }
    let Some(expected) = state.token.as_deref() else {
        return false;
    };
    let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(provided) = auth.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(expected.as_bytes(), provided.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct ActiveBlob {
    req_id: RequestId,
    hash: ContentHash,
    writer: BlobWriter,
}

struct ConnectionContext {
    state: Arc<ServerState>,
    out_tx: mpsc::Sender<Message>,
    active_blobs: HashMap<u32, ActiveBlob>,
    active_builds: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
}

async fn send_json<T: serde::Serialize>(tx: &mpsc::Sender<Message>, value: &T) {
    if let Ok(text) = serde_json::to_string(value) {
        let _ = tx.send(Message::Text(text.into())).await;
    }
}

async fn send_err(tx: &mpsc::Sender<Message>, id: RequestId, code: i32, msg: impl Into<String>) {
    let resp = JsonRpcResponse::err(id, JsonRpcError::new(code, msg));
    send_json(tx, &resp).await;
}

pub async fn handle_socket(socket: WebSocket, state: Arc<ServerState>) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(256);

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    let mut ctx = ConnectionContext {
        state,
        out_tx,
        active_blobs: HashMap::new(),
        active_builds: Arc::new(Mutex::new(HashMap::new())),
    };

    while let Some(frame_res) = ws_stream.next().await {
        match frame_res {
            Ok(Message::Text(text)) => {
                handle_text_message(&mut ctx, text.as_str()).await;
            }
            Ok(Message::Binary(bytes)) => {
                handle_binary_message(&mut ctx, &bytes).await;
            }
            Ok(Message::Ping(payload)) => {
                let _ = ctx.out_tx.send(Message::Pong(payload)).await;
            }
            Ok(Message::Close(_)) => break,
            Ok(Message::Pong(_)) => {}
            Err(err) => {
                debug!(?err, "websocket read error");
                break;
            }
        }
    }

    // Cancel any running builds owned by this dropped WebSocket connection.
    let builds = ctx.active_builds.lock().await;
    for cancel_tx in builds.values() {
        let _ = cancel_tx.send(true);
    }
    drop(builds);
    drop(ctx.out_tx);
    let _ = writer_task.await;
}

/// Serve a single cloudbuild RPC build session over an outbound `tokio-tungstenite` WebSocket
/// (used by the mesh agent when accepting a reverse-tunneled `/mesh/session/:id` connection).
pub async fn handle_tungstenite_socket(
    socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    state: Arc<ServerState>,
) {
    use tokio_tungstenite::tungstenite::Message as TMsg;

    let (mut ws_sink, mut ws_stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(256);

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let wire = match msg {
                Message::Text(t) => TMsg::Text(t.to_string().into()),
                Message::Binary(b) => TMsg::Binary(b),
                Message::Ping(p) => TMsg::Ping(p),
                Message::Pong(p) => TMsg::Pong(p),
                Message::Close(_) => TMsg::Close(None),
            };
            if ws_sink.send(wire).await.is_err() {
                break;
            }
        }
    });

    let mut ctx = ConnectionContext {
        state,
        out_tx,
        active_blobs: HashMap::new(),
        active_builds: Arc::new(Mutex::new(HashMap::new())),
    };

    while let Some(frame_res) = ws_stream.next().await {
        match frame_res {
            Ok(TMsg::Text(text)) => {
                handle_text_message(&mut ctx, text.as_str()).await;
            }
            Ok(TMsg::Binary(bytes)) => {
                handle_binary_message(&mut ctx, &bytes).await;
            }
            Ok(TMsg::Ping(payload)) => {
                let _ = ctx.out_tx.send(Message::Pong(payload)).await;
            }
            Ok(TMsg::Close(_)) => break,
            Ok(TMsg::Pong(_)) | Ok(TMsg::Frame(_)) => {}
            Err(err) => {
                debug!(?err, "mesh session websocket read error");
                break;
            }
        }
    }

    let builds = ctx.active_builds.lock().await;
    for cancel_tx in builds.values() {
        let _ = cancel_tx.send(true);
    }
    drop(builds);
    drop(ctx.out_tx);
    let _ = writer_task.await;
}

async fn handle_text_message(ctx: &mut ConnectionContext, text: &str) {
    let msg = match JsonRpcMessage::parse_str(text) {
        Ok(m) => m,
        Err(err) => {
            warn!(?err, "invalid JSON-RPC frame");
            return;
        }
    };

    match msg {
        JsonRpcMessage::Request(req) => handle_request(ctx, req).await,
        JsonRpcMessage::Notification(notif) => handle_notification(ctx, notif).await,
        JsonRpcMessage::Response(_) => {}
    }
}

async fn handle_notification(ctx: &mut ConnectionContext, notif: JsonRpcNotification) {
    if notif.method == methods::EXEC_CANCEL
        && let Ok(params) = serde_json::from_value::<ExecCancelParams>(notif.params)
    {
        let guard = ctx.active_builds.lock().await;
        if let Some(tx) = guard.get(&params.build_id) {
            let _ = tx.send(true);
        }
    }
}

async fn handle_request(ctx: &mut ConnectionContext, req: JsonRpcRequest) {
    match req.method.as_str() {
        methods::HOST_INFO => {
            if let Ok(resp) = JsonRpcResponse::ok(req.id, &ctx.state.host_info) {
                send_json(&ctx.out_tx, &resp).await;
            }
        }
        methods::WORKSPACE_DIFF => {
            let params: WorkspaceDiffParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let mut missing = Vec::new();
            let mut seen = std::collections::BTreeSet::new();
            for entry in &params.manifest.entries {
                if let ManifestEntryKind::File { hash, .. } = entry.kind
                    && seen.insert(hash)
                    && !ctx.state.cas.contains(hash)
                {
                    missing.push(hash);
                }
            }
            if let Ok(resp) = JsonRpcResponse::ok(
                req.id,
                WorkspaceDiffResult {
                    missing_blobs: missing,
                },
            ) {
                send_json(&ctx.out_tx, &resp).await;
            }
        }
        methods::BLOB_FETCH_PACKS => {
            let params: BlobFetchPacksParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let state = Arc::clone(&ctx.state);
            let out_tx = ctx.out_tx.clone();
            let req_id = req.id;
            tokio::spawn(async move {
                match fetch_and_store_lz4_packs(&state, &params.packs).await {
                    Ok((stored_blobs, bytes)) => {
                        if let Ok(resp) = JsonRpcResponse::ok(
                            req_id,
                            BlobFetchPacksResult {
                                stored_blobs,
                                bytes,
                            },
                        ) {
                            send_json(&out_tx, &resp).await;
                        }
                    }
                    Err(e) => {
                        send_err(&out_tx, req_id, error_codes::INTERNAL_ERROR, e.to_string()).await;
                    }
                }
            });
        }
        methods::BLOB_PUT => {
            let params: BlobPutParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            if params.len == 0 {
                match ctx.state.cas.put_bytes(params.hash, &[]) {
                    Ok(()) => {
                        if let Ok(resp) = JsonRpcResponse::ok(
                            req.id,
                            BlobPutResult {
                                hash: params.hash,
                                stored: true,
                            },
                        ) {
                            send_json(&ctx.out_tx, &resp).await;
                        }
                    }
                    Err(e) => {
                        let code = cas_error_code(&e);
                        send_err(&ctx.out_tx, req.id, code, e.to_string()).await;
                    }
                }
                return;
            }
            if ctx.active_blobs.contains_key(&params.stream_id) {
                send_err(
                    &ctx.out_tx,
                    req.id,
                    error_codes::STREAM_ERROR,
                    format!("stream_id {} already active", params.stream_id),
                )
                .await;
                return;
            }
            match ctx.state.cas.begin_write(params.hash, params.len) {
                Ok(writer) => {
                    ctx.active_blobs.insert(
                        params.stream_id,
                        ActiveBlob {
                            req_id: req.id,
                            hash: params.hash,
                            writer,
                        },
                    );
                }
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INTERNAL_ERROR,
                        e.to_string(),
                    )
                    .await;
                }
            }
        }
        methods::WORKSPACE_APPLY => {
            let params: WorkspaceApplyParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let lock = ctx.state.workspace_lock(&params.workspace_id).await;
            let _guard = lock.lock().await;
            let src_dir = ctx.state.workspace_src_dir(&params.workspace_id);
            let cas = ctx.state.cas.clone();
            let manifest = params.manifest;
            let preserve_dirs = params.preserve_dirs;
            let res = tokio::task::spawn_blocking(move || {
                apply_manifest(&src_dir, &cas, &manifest, &preserve_dirs)
            })
            .await;
            match res {
                Ok(Ok(stats)) => {
                    if let Ok(resp) = JsonRpcResponse::ok(
                        req.id,
                        WorkspaceApplyResult {
                            written: stats.written,
                            deleted: stats.deleted,
                            unchanged: stats.unchanged,
                        },
                    ) {
                        send_json(&ctx.out_tx, &resp).await;
                    }
                }
                Ok(Err(e)) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::BLOB_MISSING,
                        e.to_string(),
                    )
                    .await;
                }
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INTERNAL_ERROR,
                        e.to_string(),
                    )
                    .await;
                }
            }
        }
        methods::EXEC_RUN => {
            let params: ExecRunParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let build_id = format!("b-{}", BUILD_SEQ.fetch_add(1, Ordering::Relaxed));
            let (cancel_tx, cancel_rx) = watch::channel(false);
            ctx.active_builds
                .lock()
                .await
                .insert(build_id.clone(), cancel_tx);

            let state = ctx.state.clone();
            let out_tx = ctx.out_tx.clone();
            let active_builds = ctx.active_builds.clone();
            let req_id = req.id;

            tokio::spawn(async move {
                run_exec(state, out_tx, req_id, build_id.clone(), params, cancel_rx).await;
                active_builds.lock().await.remove(&build_id);
            });
        }
        methods::EXEC_CANCEL => {
            let params: ExecCancelParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let cancelled = {
                let guard = ctx.active_builds.lock().await;
                if let Some(tx) = guard.get(&params.build_id) {
                    let _ = tx.send(true);
                    true
                } else {
                    false
                }
            };
            if let Ok(resp) =
                JsonRpcResponse::ok(req.id, serde_json::json!({ "cancelled": cancelled }))
            {
                send_json(&ctx.out_tx, &resp).await;
            }
        }
        methods::ARTIFACT_GET => {
            let params: ArtifactGetParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    send_err(
                        &ctx.out_tx,
                        req.id,
                        error_codes::INVALID_PARAMS,
                        e.to_string(),
                    )
                    .await;
                    return;
                }
            };
            let state = ctx.state.clone();
            let out_tx = ctx.out_tx.clone();
            let req_id = req.id;
            tokio::spawn(async move {
                stream_artifact(state, out_tx, req_id, params).await;
            });
        }
        other => {
            send_err(
                &ctx.out_tx,
                req.id,
                error_codes::METHOD_NOT_FOUND,
                format!("unknown method {other:?}"),
            )
            .await;
        }
    }
}

async fn handle_binary_message(ctx: &mut ConnectionContext, bytes: &[u8]) {
    let frame = match BinaryFrame::decode(bytes) {
        Ok(f) => f,
        Err(e) => {
            warn!(?e, "invalid binary frame");
            return;
        }
    };
    if frame.kind != FrameKind::BlobChunk {
        return;
    }
    let Some(mut active) = ctx.active_blobs.remove(&frame.stream_id) else {
        warn!(stream_id = frame.stream_id, "chunk for unknown blob stream");
        return;
    };

    if let Err(e) = active.writer.write_chunk(&frame.payload) {
        let code = cas_error_code(&e);
        send_err(&ctx.out_tx, active.req_id, code, e.to_string()).await;
        return;
    }

    if active.writer.written() < active.writer.expected_len() {
        ctx.active_blobs.insert(frame.stream_id, active);
        return;
    }

    match active.writer.finish() {
        Ok(()) => {
            if let Ok(resp) = JsonRpcResponse::ok(
                active.req_id,
                BlobPutResult {
                    hash: active.hash,
                    stored: true,
                },
            ) {
                send_json(&ctx.out_tx, &resp).await;
            }
        }
        Err(e) => {
            let code = cas_error_code(&e);
            send_err(&ctx.out_tx, active.req_id, code, e.to_string()).await;
        }
    }
}

fn cas_error_code(err: &CasError) -> i32 {
    match err {
        CasError::HashMismatch { .. } | CasError::LengthMismatch { .. } => {
            error_codes::HASH_MISMATCH
        }
        CasError::MissingBlob(_) => error_codes::BLOB_MISSING,
        CasError::Io(_) => error_codes::INTERNAL_ERROR,
    }
}

async fn send_phase(tx: &mpsc::Sender<Message>, build_id: &str, phase: ExecPhase) {
    if let Ok(notif) = JsonRpcNotification::new(
        methods::EXEC_STATE,
        ExecStateParams {
            build_id: build_id.to_owned(),
            phase,
        },
    ) {
        send_json(tx, &notif).await;
    }
}

async fn send_cancelled_exec_result(
    state: &ServerState,
    src_dir: &Path,
    out_tx: &mpsc::Sender<Message>,
    req_id: RequestId,
    build_id: String,
    started: Instant,
) {
    send_phase(out_tx, &build_id, ExecPhase::Done).await;
    let workspace_root = if state.docker_image.is_some() {
        "/workspace/src".to_owned()
    } else {
        src_dir.to_string_lossy().into_owned()
    };
    if let Ok(resp) = JsonRpcResponse::ok(
        req_id,
        ExecRunResult {
            build_id,
            exit_code: 130,
            duration_ms: started.elapsed().as_millis() as u64,
            workspace_root,
            artifacts: Vec::new(),
        },
    ) {
        send_json(out_tx, &resp).await;
    }
}

async fn run_exec(
    state: Arc<ServerState>,
    out_tx: mpsc::Sender<Message>,
    req_id: RequestId,
    build_id: String,
    params: ExecRunParams,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let started = Instant::now();
    let src_dir = state.workspace_src_dir(&params.workspace_id);
    let target_dir = state.workspace_target_dir(&params.workspace_id);

    send_phase(&out_tx, &build_id, ExecPhase::Queued).await;

    let lock = state.workspace_lock(&params.workspace_id).await;
    let _ws_guard = tokio::select! {
        biased;
        _ = wait_cancelled(&mut cancel_rx) => {
            send_cancelled_exec_result(&state, &src_dir, &out_tx, req_id, build_id, started).await;
            return;
        }
        guard = lock.lock() => guard,
    };

    if *cancel_rx.borrow() {
        send_cancelled_exec_result(&state, &src_dir, &out_tx, req_id, build_id, started).await;
        return;
    }

    if let Err(e) = fs::create_dir_all(&src_dir).and_then(|()| fs::create_dir_all(&target_dir)) {
        send_err(&out_tx, req_id, error_codes::INTERNAL_ERROR, e.to_string()).await;
        return;
    }

    let cwd = match &params.cwd_rel {
        Some(rel) => rel.join_under(&src_dir),
        None => src_dir.clone(),
    };

    let build_started_wall = SystemTime::now();
    send_phase(&out_tx, &build_id, ExecPhase::Running).await;

    // For JS/TS builds (bun, vite, pnpm, npm), automatically ensure Linux/host node_modules
    // are installed whenever package.json / bun.lock changed or node_modules is absent.
    if state.docker_image.is_none()
        && matches!(params.program.as_str(), "bun" | "vite" | "bunx")
        && let Err(e) = ensure_js_dependencies(
            &state.workspace_dir(&params.workspace_id),
            &src_dir,
            &cwd,
            &out_tx,
            &build_id,
        )
        .await
    {
        send_err(
            &out_tx,
            req_id,
            error_codes::BUILD_FAILED_TO_SPAWN,
            format!("failed to install JS dependencies: {e}"),
        )
        .await;
        return;
    }

    if *cancel_rx.borrow() {
        send_cancelled_exec_result(&state, &src_dir, &out_tx, req_id, build_id, started).await;
        return;
    }

    let mut cmd = build_exec_command(&state, &src_dir, &target_dir, &cwd, &params);
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            send_err(
                &out_tx,
                req_id,
                error_codes::BUILD_FAILED_TO_SPAWN,
                format!("failed to spawn {:?}: {e}", params.program),
            )
            .await;
            return;
        }
    };

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let out_task = stdout.map(|mut reader| {
        let tx = out_tx.clone();
        let bid = build_id.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 8192];
            while let Ok(n) = reader.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                if let Ok(notif) = JsonRpcNotification::new(
                    methods::EXEC_OUTPUT,
                    ExecOutputParams {
                        build_id: bid.clone(),
                        stream: OutputStream::Stdout,
                        text,
                    },
                ) {
                    send_json(&tx, &notif).await;
                }
            }
        })
    });

    let err_task = stderr.map(|mut reader| {
        let tx = out_tx.clone();
        let bid = build_id.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 8192];
            while let Ok(n) = reader.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                if let Ok(notif) = JsonRpcNotification::new(
                    methods::EXEC_OUTPUT,
                    ExecOutputParams {
                        build_id: bid.clone(),
                        stream: OutputStream::Stderr,
                        text,
                    },
                ) {
                    send_json(&tx, &notif).await;
                }
            }
        })
    });

    let exit_code = tokio::select! {
        status = child.wait() => {
            match status {
                Ok(s) => s.code().unwrap_or(1),
                Err(_) => 1,
            }
        }
        _ = wait_cancelled(&mut cancel_rx) => {
            terminate_process_group(&mut child).await;
            130
        }
    };

    if let Some(t) = out_task {
        let _ = t.await;
    }
    if let Some(t) = err_task {
        let _ = t.await;
    }

    let artifacts = if exit_code == 0 && params.fetch_artifacts {
        send_phase(&out_tx, &build_id, ExecPhase::Collecting).await;
        let sdir = src_dir.clone();
        let cdir = cwd.clone();
        let tdir = target_dir.clone();
        let artifact_dirs = params.artifact_dirs.clone();
        let cargo_args = params.args.clone();
        let is_cargo = params.program == "cargo";
        tokio::task::spawn_blocking(move || {
            if !artifact_dirs.is_empty() {
                collect_workspace_artifact_dirs(&sdir, &cdir, &artifact_dirs, build_started_wall)
            } else if is_cargo {
                collect_cargo_artifacts(&tdir, build_started_wall, &cargo_args)
            } else {
                Vec::new()
            }
        })
        .await
        .unwrap_or_default()
    } else {
        Vec::new()
    };

    send_phase(&out_tx, &build_id, ExecPhase::Done).await;

    let workspace_root = if state.docker_image.is_some() {
        "/workspace/src".to_owned()
    } else {
        src_dir.to_string_lossy().into_owned()
    };

    if let Ok(resp) = JsonRpcResponse::ok(
        req_id,
        ExecRunResult {
            build_id,
            exit_code,
            duration_ms: started.elapsed().as_millis() as u64,
            workspace_root,
            artifacts,
        },
    ) {
        send_json(&out_tx, &resp).await;
    }
}

async fn terminate_process_group(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pgid_arg = format!("-{pid}");
        let _ = tokio::process::Command::new("/bin/kill")
            .args(["-TERM", "--", &pgid_arg])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        if tokio::time::timeout(Duration::from_millis(250), child.wait())
            .await
            .is_ok()
        {
            return;
        }
        let _ = tokio::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &pgid_arg])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

fn build_exec_command(
    state: &ServerState,
    src_dir: &Path,
    target_dir: &Path,
    cwd: &Path,
    params: &ExecRunParams,
) -> Command {
    let color_val = match params.color {
        ColorMode::Always => "always",
        ColorMode::Never => "never",
        ColorMode::Auto => "auto",
    };

    if let Some(image) = &state.docker_image {
        let mut cmd = Command::new("docker");
        cmd.arg("run").arg("--rm");
        if let Some(cores) = state.resource_limits.max_cores.filter(|&c| c > 0) {
            cmd.arg("--cpus").arg(cores.to_string());
        }
        if let Some(mem_mb) = state.resource_limits.max_memory_mb.filter(|&m| m > 0) {
            cmd.arg("--memory").arg(format!("{mem_mb}m"));
        }
        cmd.arg("-v")
            .arg(format!("{}:/workspace/src", src_dir.display()));
        cmd.arg("-v")
            .arg(format!("{}:/workspace/target", target_dir.display()));
        let rel_workdir = match &params.cwd_rel {
            Some(r) => format!("/workspace/src/{}", r.as_str()),
            None => "/workspace/src".to_owned(),
        };
        cmd.arg("-w").arg(rel_workdir);
        cmd.arg("-e").arg("CARGO_TARGET_DIR=/workspace/target");
        cmd.arg("-e").arg(format!("CARGO_TERM_COLOR={color_val}"));
        if let Some(cores) = state.resource_limits.max_cores.filter(|&c| c > 0) {
            let cs = cores.to_string();
            for key in [
                "CARGO_BUILD_JOBS",
                "RAYON_NUM_THREADS",
                "CMAKE_BUILD_PARALLEL_LEVEL",
                "NUM_JOBS",
            ] {
                if !params.env.contains_key(key) {
                    cmd.arg("-e").arg(format!("{key}={cs}"));
                }
            }
            if !params.env.contains_key("MAKEFLAGS") {
                cmd.arg("-e").arg(format!("MAKEFLAGS=-j{cs}"));
            }
        }
        for (k, v) in &params.env {
            cmd.arg("-e").arg(format!("{k}={v}"));
        }
        cmd.arg(image).arg(&params.program).args(&params.args);
        return cmd;
    }

    let resolved_program: PathBuf = if params.program == "vite" {
        let local_bin = cwd.join("node_modules/.bin/vite");
        let root_bin = src_dir.join("node_modules/.bin/vite");
        if local_bin.is_file() {
            local_bin
        } else if root_bin.is_file() {
            root_bin
        } else {
            PathBuf::from(&params.program)
        }
    } else {
        PathBuf::from(&params.program)
    };

    let mut cmd = if state.resource_limits.low_priority {
        #[cfg(target_os = "macos")]
        {
            if Path::new("/usr/sbin/taskpolicy").is_file() {
                let mut c = Command::new("/usr/sbin/taskpolicy");
                c.arg("-b").arg(&resolved_program).args(&params.args);
                c
            } else {
                let mut c = Command::new("nice");
                c.arg("-n")
                    .arg("10")
                    .arg(&resolved_program)
                    .args(&params.args);
                c
            }
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            let mut c = Command::new("nice");
            c.arg("-n")
                .arg("10")
                .arg(&resolved_program)
                .args(&params.args);
            c
        }
        #[cfg(not(unix))]
        {
            let mut c = Command::new(&resolved_program);
            c.args(&params.args);
            c
        }
    } else {
        let mut c = Command::new(&resolved_program);
        c.args(&params.args);
        c
    };
    cmd.current_dir(cwd)
        .env("CARGO_TARGET_DIR", target_dir)
        .env("CARGO_TERM_COLOR", color_val)
        .env("CLOUDBUILD", "local")
        .env("CARGO_CLOUD", "local");
    if let Some(cores) = state.resource_limits.max_cores.filter(|&c| c > 0) {
        let cs = cores.to_string();
        for key in [
            "CARGO_BUILD_JOBS",
            "RAYON_NUM_THREADS",
            "CMAKE_BUILD_PARALLEL_LEVEL",
            "NUM_JOBS",
        ] {
            if !params.env.contains_key(key) {
                cmd.env(key, &cs);
            }
        }
        if !params.env.contains_key("MAKEFLAGS") {
            cmd.env("MAKEFLAGS", format!("-j{cs}"));
        }
    }
    #[cfg(target_os = "macos")]
    {
        if params
            .env
            .get("DEVELOPER_DIR")
            .is_none_or(|v| v.trim().is_empty())
            && std::env::var_os("DEVELOPER_DIR").is_none()
            && let Some(dev_dir) = detect_macos_developer_dir()
        {
            cmd.env("DEVELOPER_DIR", dev_dir);
        }
        if params
            .env
            .get("SDKROOT")
            .is_none_or(|v| v.trim().is_empty())
            && std::env::var_os("SDKROOT").is_none()
            && let Some(sdkroot) = detect_macos_sdkroot()
        {
            cmd.env("SDKROOT", sdkroot);
        }
    }
    for (k, v) in &params.env {
        // Don't clobber auto-populated macOS Xcode/SDK env vars with empty strings.
        #[cfg(target_os = "macos")]
        if (k == "DEVELOPER_DIR" || k == "SDKROOT") && v.trim().is_empty() {
            continue;
        }
        cmd.env(k, v);
    }
    cmd
}

#[cfg(target_os = "macos")]
fn detect_macos_developer_dir() -> Option<&'static str> {
    static DEV_DIR: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    DEV_DIR
        .get_or_init(|| {
            if let Ok(out) = std::process::Command::new("xcode-select")
                .arg("-p")
                .output()
                && out.status.success()
            {
                let p = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                if !p.is_empty() && Path::new(&p).is_dir() {
                    return Some(p);
                }
            }
            for fallback in [
                "/Applications/Xcode.app/Contents/Developer",
                "/Library/Developer/CommandLineTools",
            ] {
                if Path::new(fallback).is_dir() {
                    return Some(fallback.to_owned());
                }
            }
            None
        })
        .as_deref()
}

#[cfg(target_os = "macos")]
fn detect_macos_sdkroot() -> Option<&'static str> {
    static SDKROOT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    SDKROOT
        .get_or_init(|| {
            // Prefer the versionless `MacOSX.sdk` symlink over version-pinned paths like
            // `MacOSX26.2.sdk` / `MacOSX26.5.sdk` so Cargo build scripts (e.g. `platform-macos`)
            // emit host-portable `-Lnative=.../SDKs/MacOSX.sdk/usr/lib/swift` paths that remain
            // valid when a downstream Bazel link action runs on a different macOS peer!
            if let Some(dev_dir) = detect_macos_developer_dir() {
                for rel in [
                    "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk",
                    "SDKs/MacOSX.sdk",
                ] {
                    let candidate = Path::new(dev_dir).join(rel);
                    if candidate.is_dir() {
                        return Some(candidate.to_string_lossy().into_owned());
                    }
                }
            }
            if let Ok(out) = std::process::Command::new("xcrun")
                .args(["--sdk", "macosx", "--show-sdk-path"])
                .output()
                && out.status.success()
            {
                let p = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                if !p.is_empty() && Path::new(&p).is_dir() {
                    if let Some(parent) = Path::new(&p).parent() {
                        let unversioned = parent.join("MacOSX.sdk");
                        if unversioned.is_dir() {
                            return Some(unversioned.to_string_lossy().into_owned());
                        }
                    }
                    return Some(p);
                }
            }
            for fallback in [
                "/Applications/Xcode.app/Contents/Developer/Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk",
                "/Library/Developer/CommandLineTools/SDKs/MacOSX.sdk",
            ] {
                if Path::new(fallback).is_dir() {
                    return Some(fallback.to_owned());
                }
            }
            None
        })
        .as_deref()
}

/// Ensure JS dependencies (`node_modules/`) are installed on the remote host using `bun install`
/// whenever `package.json` or `bun.lock` changes, caching the stamp so warm builds skip installs.
async fn ensure_js_dependencies(
    ws_dir: &Path,
    src_dir: &Path,
    cwd: &Path,
    out_tx: &mpsc::Sender<Message>,
    build_id: &str,
) -> Result<()> {
    let install_root = if src_dir.join("package.json").is_file() {
        src_dir
    } else if cwd.join("package.json").is_file() {
        cwd
    } else {
        return Ok(());
    };

    let mut hasher = blake3::Hasher::new();
    for candidate in [
        install_root.join("package.json"),
        install_root.join("bun.lock"),
        cwd.join("package.json"),
    ] {
        if let Ok(bytes) = fs::read(&candidate) {
            hasher.update(candidate.to_string_lossy().as_bytes());
            hasher.update(&bytes);
        }
    }
    let deps_hash = hasher.finalize().to_hex().to_string();
    let stamp_path = ws_dir.join(".cloudbuild-js-deps.hash");
    let has_node_modules = install_root.join("node_modules").is_dir();

    if has_node_modules
        && fs::read_to_string(&stamp_path)
            .map(|s| s.trim() == deps_hash)
            .unwrap_or(false)
    {
        return Ok(());
    }

    if let Ok(notif) = JsonRpcNotification::new(
        methods::EXEC_OUTPUT,
        ExecOutputParams {
            build_id: build_id.to_owned(),
            stream: OutputStream::Stderr,
            text: "cloudbuild: installing remote JS dependencies with `bun install`...\n"
                .to_owned(),
        },
    ) {
        send_json(out_tx, &notif).await;
    }

    let output = Command::new("bun")
        .arg("install")
        .current_dir(install_root)
        .env("CLOUDBUILD", "local")
        .output()
        .await
        .context("running `bun install` on remote host")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("`bun install` exited with {}: {}", output.status, stderr);
    }

    fs::write(&stamp_path, &deps_hash)?;
    Ok(())
}

/// Collect files, symlinks, and directory markers inside explicitly requested output directories
/// (e.g. `dist/` for Vite builds, `NpmPackageExtract` / `CopyToDirectory` tree artifacts for RBE),
/// resolving each directory under `cwd` (or `src_dir`) and returning paths relative to `src_dir`.
///
/// NOTE: Intentionally does NOT filter by `mtime >= since` because tarball extractors (such as
/// `NpmPackageExtract`) and `cp -p` preserve historical archive mtimes (e.g. 1985-10-26).
fn collect_workspace_artifact_dirs(
    src_dir: &Path,
    cwd: &Path,
    dirs: &[RelPath],
    _since: SystemTime,
) -> Vec<ArtifactMeta> {
    let mut out = Vec::new();
    for rel_dir in dirs {
        let cwd_candidate = rel_dir.join_under(cwd);
        let full_dir = if cwd_candidate.is_dir() {
            cwd_candidate
        } else {
            rel_dir.join_under(src_dir)
        };
        if !full_dir.is_dir() {
            continue;
        }
        // Emit an explicit directory marker so callers (e.g. REAPI v2.1+ output_paths)
        // recognize even empty or symlink-only output directories cleanly.
        if let Ok(rel_os) = full_dir.strip_prefix(src_dir)
            && let Ok(dir_rel) = RelPath::from_os_relative(rel_os)
        {
            out.push(ArtifactMeta {
                path: dir_rel,
                hash: ContentHash::from_bytes(*blake3::hash(b"").as_bytes()),
                len: 0,
                mode: 0o040755,
                executable: false,
                symlink_target: None,
                is_dir: true,
            });
        }
        collect_tree_rec(src_dir, &full_dir, &mut out);
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

#[cfg(unix)]
fn ensure_readable_artifact_entry(path: &Path, meta: &fs::Metadata) {
    use std::os::unix::fs::PermissionsExt;
    if meta.file_type().is_symlink() {
        return;
    }
    let mode = meta.permissions().mode();
    let wanted = if meta.is_dir() {
        mode | 0o700
    } else {
        mode | 0o400
    };
    if wanted != mode {
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(wanted));
    }
}

#[cfg(not(unix))]
fn ensure_readable_artifact_entry(_path: &Path, _meta: &fs::Metadata) {}

fn collect_tree_rec(root: &Path, dir: &Path, out: &mut Vec<ArtifactMeta>) {
    if let Ok(meta) = fs::symlink_metadata(dir) {
        ensure_readable_artifact_entry(dir, &meta);
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            let Ok(target) = fs::read_link(&path) else {
                continue;
            };
            let Ok(rel_os) = path.strip_prefix(root) else {
                continue;
            };
            let Ok(rel_path) = RelPath::from_os_relative(rel_os) else {
                continue;
            };
            out.push(ArtifactMeta {
                path: rel_path,
                hash: ContentHash::from_bytes(*blake3::hash(b"").as_bytes()),
                len: 0,
                mode: 0o120777,
                executable: false,
                symlink_target: Some(target.to_string_lossy().into_owned()),
                is_dir: false,
            });
            continue;
        }
        ensure_readable_artifact_entry(&path, &meta);
        if meta.is_dir() {
            collect_tree_rec(root, &path, out);
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let Ok(rel_os) = path.strip_prefix(root) else {
            continue;
        };
        let Ok(rel_path) = RelPath::from_os_relative(rel_os) else {
            continue;
        };
        let Ok((hash, len)) = hash_file(&path) else {
            continue;
        };
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let (mode, executable) = artifact_mode(&meta, name);
        out.push(ArtifactMeta {
            path: rel_path,
            hash,
            len,
            mode,
            executable,
            symlink_target: None,
            is_dir: false,
        });
    }
}

/// Discover top-level executable/library artifacts inside `<target_dir>/<profile>/`.
fn cargo_active_profile(args: &[String]) -> String {
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--release" || a == "-r" {
            return "release".to_owned();
        }
        if let Some(p) = a.strip_prefix("--profile=") {
            return if p == "dev" { "debug" } else { p }.to_owned();
        }
        if a == "--profile"
            && let Some(p) = args.get(i + 1)
        {
            return if p == "dev" { "debug" } else { p.as_str() }.to_owned();
        }
        i += 1;
    }
    "debug".to_owned()
}

fn cargo_explicit_bins(args: &[String]) -> Vec<String> {
    let mut bins = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if let Some(b) = a.strip_prefix("--bin=") {
            bins.push(b.to_owned());
        } else if a == "--bin"
            && let Some(b) = args.get(i + 1)
        {
            bins.push(b.clone());
            i += 1;
        }
        i += 1;
    }
    bins
}

fn collect_cargo_artifacts(
    target_dir: &Path,
    since: SystemTime,
    cargo_args: &[String],
) -> Vec<ArtifactMeta> {
    let cutoff = since.checked_sub(Duration::from_secs(2)).unwrap_or(since);
    let active_profile = cargo_active_profile(cargo_args);
    let explicit_bins = cargo_explicit_bins(cargo_args);
    let mut artifacts = Vec::new();

    let profile_dir = target_dir.join(&active_profile);
    if profile_dir.is_dir() {
        collect_profile_dir(target_dir, &profile_dir, cutoff, &explicit_bins, &mut artifacts);
    }

    artifacts.sort_by(|a, b| a.path.cmp(&b.path));
    artifacts
}

fn collect_profile_dir(
    target_dir: &Path,
    profile_dir: &Path,
    cutoff: SystemTime,
    explicit_bins: &[String],
    out: &mut Vec<ArtifactMeta>,
) {
    let Ok(entries) = fs::read_dir(profile_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.')
            || name.ends_with(".d")
            || name.ends_with(".rmeta")
            || name.ends_with(".rlib")
            || name == "CACHEDIR.TAG"
        {
            continue;
        }
        if !explicit_bins.is_empty() {
            let stem = name.strip_suffix(".exe").unwrap_or(name);
            if !explicit_bins.iter().any(|b| b == stem) {
                continue;
            }
        } else {
            let (_, exec) = artifact_mode(&meta, name);
            let fresh = meta.modified().map(|m| m >= cutoff).unwrap_or(false);
            if !exec && !fresh {
                continue;
            }
        }

        let Ok(rel_under_target) = path.strip_prefix(target_dir) else {
            continue;
        };
        let rel_with_target = Path::new("target").join(rel_under_target);
        let Ok(rel_path) = RelPath::from_os_relative(&rel_with_target) else {
            continue;
        };
        let Ok((hash, len)) = hash_file(&path) else {
            continue;
        };
        let (mode, executable) = artifact_mode(&meta, name);
        out.push(ArtifactMeta {
            path: rel_path,
            hash,
            len,
            mode,
            executable,
            symlink_target: None,
            is_dir: false,
        });
    }
}

#[cfg(unix)]
fn artifact_mode(meta: &fs::Metadata, _name: &str) -> (u32, bool) {
    use std::os::unix::fs::PermissionsExt;
    let exec = meta.permissions().mode() & 0o111 != 0;
    (if exec { 0o755 } else { 0o644 }, exec)
}

#[cfg(not(unix))]
fn artifact_mode(_meta: &fs::Metadata, name: &str) -> (u32, bool) {
    let exec = name.ends_with(".exe");
    (if exec { 0o755 } else { 0o644 }, exec)
}

async fn stream_artifact(
    state: Arc<ServerState>,
    out_tx: mpsc::Sender<Message>,
    req_id: RequestId,
    params: ArtifactGetParams,
) {
    // Cargo artifacts live under `<ws>/target/...`, whereas generic tool outputs (e.g. `dist/...`)
    // live under `<ws>/src/...`.
    let full_path = if params.path.as_str().starts_with("target/") {
        params
            .path
            .join_under(&state.workspace_dir(&params.workspace_id))
    } else {
        params
            .path
            .join_under(&state.workspace_src_dir(&params.workspace_id))
    };

    let meta = match fs::metadata(&full_path) {
        Ok(m) if m.is_file() => m,
        _ => {
            send_err(
                &out_tx,
                req_id,
                error_codes::ARTIFACT_NOT_FOUND,
                format!("artifact not found: {}", params.path),
            )
            .await;
            return;
        }
    };

    let name = full_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    let (mode, _) = artifact_mode(&meta, name);

    let mut file = match File::open(&full_path) {
        Ok(f) => f,
        Err(e) => {
            send_err(&out_tx, req_id, error_codes::INTERNAL_ERROR, e.to_string()).await;
            return;
        }
    };

    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];

    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                total += n as u64;
                let frame = BinaryFrame::new(
                    FrameKind::ArtifactChunk,
                    params.stream_id,
                    buf[..n].to_vec(),
                );
                if out_tx
                    .send(Message::Binary(frame.encode().into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(e) => {
                send_err(&out_tx, req_id, error_codes::INTERNAL_ERROR, e.to_string()).await;
                return;
            }
        }
    }

    let hash = ContentHash::from_bytes(*hasher.finalize().as_bytes());
    if let Ok(resp) = JsonRpcResponse::ok(
        req_id,
        ArtifactGetResult {
            hash,
            len: total,
            mode,
        },
    ) {
        send_json(&out_tx, &resp).await;
    }
}

fn probe_tool(program: &str, args: &[&str]) -> Option<String> {
    std::process::Command::new(program)
        .args(args)
        .env("CARGO_CLOUD", "local")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .map(|l| l.trim().to_owned())
        })
}

fn detect_host_info(opts: &ServeOptions) -> HostInfoResult {
    let rustc_v = std::process::Command::new("rustc")
        .arg("-vV")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned());

    let target_triple = rustc_v
        .as_deref()
        .and_then(|s| {
            s.lines()
                .find_map(|line| line.strip_prefix("host: ").map(str::trim))
        })
        .unwrap_or("unknown")
        .to_owned();

    let mut tools = BTreeMap::new();
    if let Some(v) = rustc_v.as_deref().and_then(|s| s.lines().next()) {
        tools.insert("rustc".to_owned(), v.trim().to_owned());
    }
    for (name, args) in [
        ("cargo", &["--version"][..]),
        ("bun", &["--version"][..]),
        ("node", &["--version"][..]),
    ] {
        if let Some(ver) = probe_tool(name, args) {
            tools.insert(name.to_owned(), ver);
        }
    }

    let runner = if opts.cloudflare_mode {
        RunnerKind::Cloudflare
    } else if opts.docker_image.is_some() {
        RunnerKind::Docker
    } else {
        RunnerKind::Native
    };

    HostInfoResult {
        protocol_version: PROTOCOL_VERSION,
        target_triple,
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        cpus: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        runner,
        digest_functions: vec![DigestFunction::Blake3, DigestFunction::Sha256],
        tools,
        images: opts.docker_image.iter().cloned().collect(),
    }
}

async fn http_get_presigned(url: &str) -> Result<Vec<u8>> {
    use http::{Method, Request, Uri};
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpStream;

    let uri: Uri = url
        .parse()
        .with_context(|| format!("invalid pack url {url}"))?;
    let scheme = uri.scheme_str().unwrap_or("https");
    let host = uri.host().context("pack url missing host")?.to_owned();
    let port = uri
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host}:{port}"));
    let pq = uri
        .path_and_query()
        .map(|p| p.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());

    let req = Request::builder()
        .method(Method::GET)
        .uri(&pq)
        .header(http::header::HOST, &authority)
        .body(Full::new(Bytes::new()))?;

    let tcp = TcpStream::connect((host.as_str(), port))
        .await
        .with_context(|| format!("connecting to {host}:{port} for pack download"))?;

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
    let body = resp.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        anyhow::bail!(
            "pack download HTTP {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(&body)
        );
    }
    Ok(body.to_vec())
}

async fn fetch_and_store_lz4_packs(
    state: &Arc<ServerState>,
    packs: &[cloudbuild_protocol::PackRef],
) -> Result<(u64, u64)> {
    use tokio::sync::Semaphore;

    let sem = Arc::new(Semaphore::new(6));
    let mut handles = Vec::with_capacity(packs.len());

    for pack in packs {
        let permit = Arc::clone(&sem).acquire_owned().await?;
        let st = Arc::clone(state);
        let url = pack.url.clone();
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let compressed = http_get_presigned(&url).await?;
            let raw = tokio::task::spawn_blocking(move || {
                lz4_flex::decompress_size_prepended(&compressed)
                    .map_err(|e| anyhow::anyhow!("lz4 decompress failed: {e}"))
            })
            .await??;

            // Unpack `[count:u32 LE][hash:32][len:u32 LE][bytes]...` and verify BLAKE3 into CAS.
            let stored = tokio::task::spawn_blocking(move || -> Result<(u64, u64)> {
                if raw.len() < 4 {
                    anyhow::bail!("truncated lz4 pack header");
                }
                let count = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
                let mut pos = 4usize;
                let mut stored_blobs = 0u64;
                let mut stored_bytes = 0u64;
                for _ in 0..count {
                    if pos + 36 > raw.len() {
                        anyhow::bail!("truncated lz4 pack entry header");
                    }
                    let mut hash_bytes = [0u8; 32];
                    hash_bytes.copy_from_slice(&raw[pos..pos + 32]);
                    let len =
                        u32::from_le_bytes(raw[pos + 32..pos + 36].try_into().unwrap()) as usize;
                    pos += 36;
                    if pos + len > raw.len() {
                        anyhow::bail!("truncated lz4 pack entry body");
                    }
                    let hash = ContentHash::from_bytes(hash_bytes);
                    st.put_verified_blob(hash, &raw[pos..pos + len])
                        .map_err(|e| anyhow::anyhow!("CAS store failed: {e}"))?;
                    pos += len;
                    stored_blobs += 1;
                    stored_bytes += len as u64;
                }
                Ok((stored_blobs, stored_bytes))
            })
            .await??;
            Ok::<(u64, u64), anyhow::Error>(stored)
        }));
    }

    let mut total_blobs = 0u64;
    let mut total_bytes = 0u64;
    for h in handles {
        let (b, n) = h.await??;
        total_blobs += b;
        total_bytes += n;
    }
    Ok((total_blobs, total_bytes))
}
