use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{IsTerminal, Read, Write};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use cloudbuild_protocol::{
    ArtifactGetParams, ArtifactGetResult, BinaryFrame, BlobFetchPacksParams, BlobFetchPacksResult,
    BlobPutParams, BlobPutResult, ColorMode, ContentHash, DEFAULT_CHUNK_SIZE, ExecCancelParams,
    ExecOutputParams, ExecRunParams, ExecRunResult, FallbackPolicy, FrameKind, HostInfoResult,
    JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, NodesListResponse,
    OutputStream, PackRef, RelPath, RequestId, RouteConstraints, WorkspaceApplyParams,
    WorkspaceApplyResult, WorkspaceDiffParams, WorkspaceDiffResult, WorkspaceId, methods,
};
use cloudbuild_sync::{find_workspace_root, scan_workspace};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::config::{Config, HostConfig};
use crate::local_mesh::{
    TransferRecord, emit_local_event_bg, emit_local_transfer, emit_local_transfer_bg,
    try_local_direct_route,
};

#[derive(Debug, Clone)]
struct DirectHttpPeer {
    node_id: String,
    base_url: String,
    token: String,
}

pub struct RpcClient {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    next_id: u64,
    next_stream_id: u32,
    routed_to: Option<String>,
    direct_peer: Option<DirectHttpPeer>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RemoteBuildSummary {
    pub exit_code: i32,
    pub duration_ms: u64,
    pub uploaded_blobs: usize,
    pub fetched_artifacts: Vec<RelPath>,
    pub routed_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stdout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stderr: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RemoteExecRequest {
    pub program: String,
    pub args: Vec<String>,
    pub fetch_artifacts: bool,
    pub preserve_dirs: Vec<RelPath>,
    pub artifact_dirs: Vec<RelPath>,
    pub constraints: RouteConstraints,
    /// When `true` (e.g. `--json`), suppress live stdout/stderr printing and return captured
    /// streams inside [`RemoteBuildSummary`].
    pub capture_output: bool,
}

impl RpcClient {
    pub async fn connect(host: &HostConfig, workspace_id: Option<&WorkspaceId>) -> Result<Self> {
        Self::connect_with_constraints(host, workspace_id, &RouteConstraints::default()).await
    }

    pub async fn connect_with_constraints(
        host: &HostConfig,
        workspace_id: Option<&WorkspaceId>,
        constraints: &RouteConstraints,
    ) -> Result<Self> {
        // Fast path: if the local daemon knows a matching peer is directly reachable on LAN/Tailscale,
        // connect peer-to-peer to `ws://<lan-ip>:9876/direct/ws` and skip the Cloudflare hairpin!
        if let Some(hit) = try_local_direct_route(constraints, workspace_id).await
            && let Some(token) = host.resolved_token()
            && let Ok(mut direct_req) = hit.ws_url.as_str().into_client_request()
            && let Ok(auth_val) = HeaderValue::from_str(&format!("Bearer {token}"))
        {
            direct_req.headers_mut().insert("Authorization", auth_val);
            if let Ok(Ok((ws, _resp))) = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                connect_async(direct_req),
            )
            .await
            {
                emit_local_event_bg(
                    "route",
                    "ok",
                    &hit.node_id,
                    format!("direct LAN session ({}ms)", hit.latency_ms),
                );
                let base_url = hit
                    .ws_url
                    .trim_end_matches("/direct/ws")
                    .replacen("ws://", "http://", 1)
                    .replacen("wss://", "https://", 1);
                return Ok(Self {
                    ws,
                    next_id: 1,
                    next_stream_id: 1,
                    routed_to: Some(format!("direct:{} ({}ms LAN)", hit.node_id, hit.latency_ms)),
                    direct_peer: Some(DirectHttpPeer {
                        node_id: hit.node_id,
                        base_url,
                        token,
                    }),
                });
            }
        }

        let ws_url = host.ws_url()?;
        let mut req = ws_url
            .as_str()
            .into_client_request()
            .with_context(|| format!("invalid WebSocket URL {ws_url:?}"))?;

        if let Some(token) = host.resolved_token() {
            let val = HeaderValue::from_str(&format!("Bearer {token}"))
                .context("invalid bearer token header")?;
            req.headers_mut().insert("Authorization", val);
        }
        if let Some(id) = &host.cf_access_client_id {
            let val = HeaderValue::from_str(id).context("invalid CF-Access-Client-Id header")?;
            req.headers_mut().insert("CF-Access-Client-Id", val);
        }
        if let Some(secret) = &host.cf_access_client_secret {
            let val =
                HeaderValue::from_str(secret).context("invalid CF-Access-Client-Secret header")?;
            req.headers_mut().insert("CF-Access-Client-Secret", val);
        }
        if let Some(ws_id) = workspace_id {
            let val = HeaderValue::from_str(ws_id.as_str())?;
            req.headers_mut().insert("X-Cloudbuild-Workspace", val);
        }
        if let Some(image) = &host.image {
            let val = HeaderValue::from_str(image)?;
            req.headers_mut().insert("X-Cloudbuild-Image", val);
        }
        if let Some(instance) = &host.instance {
            let val = HeaderValue::from_str(instance)?;
            req.headers_mut().insert("X-Cloudbuild-Instance", val);
        }
        if let Some(node) = &constraints.node {
            req.headers_mut()
                .insert("X-Cloudbuild-Node", HeaderValue::from_str(node.as_str())?);
        }
        if !constraints.require_tags.is_empty() {
            let joined = constraints
                .require_tags
                .iter()
                .map(|t| t.as_str())
                .collect::<Vec<_>>()
                .join(",");
            req.headers_mut()
                .insert("X-Cloudbuild-Require", HeaderValue::from_str(&joined)?);
        }
        if !constraints.min_versions.is_empty() {
            let joined = constraints
                .min_versions
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            req.headers_mut()
                .insert("X-Cloudbuild-Min-Versions", HeaderValue::from_str(&joined)?);
        }
        if !constraints.probes.is_empty() {
            let json = serde_json::to_vec(&constraints.probes)?;
            let encoded = base64url_encode(&json);
            req.headers_mut()
                .insert("X-Cloudbuild-Probes", HeaderValue::from_str(&encoded)?);
        }
        if let Some(os) = constraints.os {
            req.headers_mut()
                .insert("X-Cloudbuild-Os", HeaderValue::from_str(os.as_str())?);
        }
        if let Some(arch) = constraints.arch {
            req.headers_mut()
                .insert("X-Cloudbuild-Arch", HeaderValue::from_str(arch.as_str())?);
        }
        if constraints.gpu {
            req.headers_mut()
                .insert("X-Cloudbuild-Gpu", HeaderValue::from_static("true"));
        }
        if let Some(min_ram) = constraints.min_memory_mb {
            req.headers_mut().insert(
                "X-Cloudbuild-Min-Ram-Mb",
                HeaderValue::from_str(&min_ram.to_string())?,
            );
        }
        if constraints.fallback == FallbackPolicy::None {
            req.headers_mut()
                .insert("X-Cloudbuild-Fallback", HeaderValue::from_static("none"));
        }
        // Automatically hint the MeshHub to avoid routing back to the local machine unless
        // no other remote peer or container can satisfy the constraints (RBE + CLI offload).
        if constraints.node.is_none()
            && let Some(self_id) = Config::load()
                .ok()
                .and_then(|c| c.agent)
                .and_then(|a| a.name)
        {
            req.headers_mut().insert(
                "X-Cloudbuild-Avoid-Node",
                HeaderValue::from_str(self_id.as_str())?,
            );
        }

        let (ws, resp) = match connect_async(req).await {
            Ok(pair) => pair,
            Err(WsError::Http(http_resp)) => {
                let status = http_resp.status();
                let header_detail = http_resp
                    .headers()
                    .get("x-cloudbuild-error")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let body_detail = http_resp
                    .body()
                    .as_ref()
                    .map(|b| String::from_utf8_lossy(b).trim().to_string())
                    .filter(|s| !s.is_empty());
                if let Some(msg) = header_detail.or(body_detail) {
                    bail!("hub rejected connection (HTTP {status}): {msg}");
                }
                bail!("hub rejected connection (HTTP {status}) at {ws_url}");
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("connecting to cloudbuild host at {ws_url}"));
            }
        };

        let routed_to = resp
            .headers()
            .get("x-cloudbuild-routed-to")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        if let Some(target) = &routed_to {
            emit_local_event_bg("route", "info", target, "hub session established");
        }

        Ok(Self {
            ws,
            next_id: 1,
            next_stream_id: 1,
            routed_to,
            direct_peer: None,
        })
    }

    fn direct_peer(&self) -> Option<&DirectHttpPeer> {
        self.direct_peer.as_ref()
    }

    pub fn routed_to(&self) -> Option<&str> {
        self.routed_to.as_deref()
    }

    pub async fn close(mut self) {
        let _ = self.ws.close(None).await;
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn alloc_stream_id(&mut self) -> u32 {
        let id = self.next_stream_id;
        self.next_stream_id += 1;
        id
    }

    async fn send_request<P: Serialize>(&mut self, method: &str, params: &P) -> Result<u64> {
        let id = self.alloc_id();
        let req = JsonRpcRequest::new(id, method, params)?;
        let text = serde_json::to_string(&req)?;
        self.ws.send(Message::Text(text.into())).await?;
        Ok(id)
    }

    async fn send_notification<P: Serialize>(&mut self, method: &str, params: &P) -> Result<()> {
        let notif = JsonRpcNotification::new(method, params)?;
        let text = serde_json::to_string(&notif)?;
        self.ws.send(Message::Text(text.into())).await?;
        Ok(())
    }

    async fn read_response<R: DeserializeOwned>(&mut self, expected_id: u64) -> Result<R> {
        while let Some(frame) = self.ws.next().await {
            let msg = frame?;
            match msg {
                Message::Text(text) => match JsonRpcMessage::parse_str(text.as_str())? {
                    JsonRpcMessage::Response(resp) => {
                        return decode_response(resp, expected_id);
                    }
                    JsonRpcMessage::Notification(_) | JsonRpcMessage::Request(_) => {}
                },
                Message::Ping(p) => {
                    self.ws.send(Message::Pong(p)).await?;
                }
                Message::Close(_) => bail!("server closed WebSocket before responding"),
                _ => {}
            }
        }
        bail!("WebSocket ended before response for request {expected_id}")
    }

    pub async fn host_info(&mut self) -> Result<HostInfoResult> {
        let id = self
            .send_request(methods::HOST_INFO, &serde_json::json!({}))
            .await?;
        self.read_response(id).await
    }

    pub async fn workspace_diff(
        &mut self,
        params: &WorkspaceDiffParams,
    ) -> Result<WorkspaceDiffResult> {
        let id = self.send_request(methods::WORKSPACE_DIFF, params).await?;
        self.read_response(id).await
    }

    pub async fn fetch_packs(&mut self, packs: Vec<PackRef>) -> Result<BlobFetchPacksResult> {
        let id = self
            .send_request(methods::BLOB_FETCH_PACKS, &BlobFetchPacksParams { packs })
            .await?;
        self.read_response(id).await
    }

    pub async fn put_blob(&mut self, hash: ContentHash, path: &Path) -> Result<BlobPutResult> {
        let meta = fs::metadata(path)
            .with_context(|| format!("reading metadata for {}", path.display()))?;
        let len = meta.len();
        let stream_id = self.alloc_stream_id();
        let req_id = self
            .send_request(
                methods::BLOB_PUT,
                &BlobPutParams {
                    hash,
                    len,
                    stream_id,
                },
            )
            .await?;

        if len > 0 {
            let mut file = File::open(path)?;
            let mut buf = vec![0u8; DEFAULT_CHUNK_SIZE];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                let frame =
                    BinaryFrame::new(FrameKind::BlobChunk, stream_id, buf[..n].to_vec()).encode();
                self.ws.send(Message::Binary(frame.into())).await?;
            }
        }

        self.read_response(req_id).await
    }

    /// Upload an in-memory byte slice as a CAS blob over binary WebSocket frames.
    pub async fn upload_blob_bytes(
        &mut self,
        hash: ContentHash,
        data: &[u8],
    ) -> Result<BlobPutResult> {
        let len = data.len() as u64;
        let stream_id = self.alloc_stream_id();
        let req_id = self
            .send_request(
                methods::BLOB_PUT,
                &BlobPutParams {
                    hash,
                    len,
                    stream_id,
                },
            )
            .await?;

        for chunk in data.chunks(DEFAULT_CHUNK_SIZE) {
            let frame = BinaryFrame::new(FrameKind::BlobChunk, stream_id, chunk.to_vec()).encode();
            self.ws.send(Message::Binary(frame.into())).await?;
        }

        self.read_response(req_id).await
    }

    /// Upload a batch of in-memory CAS blobs using a single LZ4-compressed HTTP request over LAN
    /// (`POST /direct/blobs`) when connected to a direct peer, falling back to sequential
    /// WebSocket `blob.put` frames over WAN.
    pub async fn upload_blobs_bytes_bulk(&mut self, blobs: &[(ContentHash, Bytes)]) -> Result<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        if let Some(peer) = self.direct_peer.clone() {
            let owned: Vec<(ContentHash, Bytes)> = blobs.to_vec();
            let compressed = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
                for (hash, data) in owned {
                    enc.write_all(hash.as_bytes())?;
                    enc.write_all(&(data.len() as u64).to_le_bytes())?;
                    enc.write_all(&data)?;
                }
                Ok(enc.finish()?)
            })
            .await??;

            if direct_http_call(
                &peer,
                hyper::Method::POST,
                "/direct/blobs",
                Some("application/x-cloudbuild-blobs-lz4"),
                Bytes::from(compressed),
            )
            .await
            .is_ok()
            {
                return Ok(());
            }
        }
        for (hash, data) in blobs {
            self.upload_blob_bytes(*hash, data).await?;
        }
        Ok(())
    }

    /// Download multiple remote artifacts into memory in a single LZ4-compressed HTTP request
    /// (`POST /direct/artifacts`) when connected to a direct LAN peer. Returns `None` if no
    /// direct peer is attached or if the bulk HTTP call fails so callers can fall back to WS.
    pub async fn try_download_artifacts_bytes_bulk(
        &self,
        workspace_id: &WorkspaceId,
        paths: &[RelPath],
    ) -> Option<BTreeMap<String, Vec<u8>>> {
        if paths.is_empty() {
            return Some(BTreeMap::new());
        }
        let peer = self.direct_peer.as_ref()?;
        #[derive(Serialize)]
        struct Req<'a> {
            workspace_id: &'a str,
            paths: Vec<&'a str>,
        }
        let body = serde_json::to_vec(&Req {
            workspace_id: workspace_id.as_str(),
            paths: paths.iter().map(RelPath::as_str).collect(),
        })
        .ok()?;
        let compressed = direct_http_call(
            peer,
            hyper::Method::POST,
            "/direct/artifacts",
            Some("application/json"),
            Bytes::from(body),
        )
        .await
        .ok()?;

        tokio::task::spawn_blocking(move || -> Result<BTreeMap<String, Vec<u8>>> {
            let mut dec = lz4_flex::frame::FrameDecoder::new(std::io::Cursor::new(compressed));
            let mut out = BTreeMap::new();
            let mut plen_buf = [0u8; 4];
            let mut flen_buf = [0u8; 8];
            loop {
                match dec.read(&mut plen_buf[..1])? {
                    0 => break,
                    _ => dec.read_exact(&mut plen_buf[1..])?,
                }
                let plen = u32::from_le_bytes(plen_buf) as usize;
                let mut pbuf = vec![0u8; plen];
                dec.read_exact(&mut pbuf)?;
                let path_str = String::from_utf8(pbuf)?;
                dec.read_exact(&mut flen_buf)?;
                let flen = u64::from_le_bytes(flen_buf);
                let mut fbuf = vec![0u8; flen as usize];
                dec.read_exact(&mut fbuf)?;
                out.insert(path_str, fbuf);
            }
            Ok(out)
        })
        .await
        .ok()?
        .ok()
    }

    pub async fn workspace_apply(
        &mut self,
        params: &WorkspaceApplyParams,
    ) -> Result<WorkspaceApplyResult> {
        let id = self.send_request(methods::WORKSPACE_APPLY, params).await?;
        self.read_response(id).await
    }

    /// Execute a command without attaching a process-wide Ctrl-C listener (safe for concurrent
    /// background services such as `cloudbuild rbe`).
    pub async fn exec_run_no_signal<F>(
        &mut self,
        params: &ExecRunParams,
        mut on_output: F,
    ) -> Result<ExecRunResult>
    where
        F: FnMut(OutputStream, &str),
    {
        let req_id = self.send_request(methods::EXEC_RUN, params).await?;
        loop {
            let Some(frame) = self.ws.next().await else {
                bail!("WebSocket closed while build was running");
            };
            match frame? {
                Message::Text(text) => match JsonRpcMessage::parse_str(text.as_str())? {
                    JsonRpcMessage::Notification(notif) => {
                        if notif.method == methods::EXEC_OUTPUT
                            && let Ok(out) =
                                serde_json::from_value::<ExecOutputParams>(notif.params)
                        {
                            on_output(out.stream, &out.text);
                        }
                    }
                    JsonRpcMessage::Response(resp) => {
                        return decode_response(resp, req_id);
                    }
                    JsonRpcMessage::Request(_) => {}
                },
                Message::Ping(p) => {
                    self.ws.send(Message::Pong(p)).await?;
                }
                Message::Close(_) => bail!("server closed WebSocket during build"),
                _ => {}
            }
        }
    }

    pub async fn exec_run<F>(
        &mut self,
        params: &ExecRunParams,
        mut on_output: F,
    ) -> Result<ExecRunResult>
    where
        F: FnMut(OutputStream, &str),
    {
        let req_id = self.send_request(methods::EXEC_RUN, params).await?;
        let mut active_build_id: Option<String> = None;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    if let Some(build_id) = active_build_id.clone() {
                        let _ = self
                            .send_notification(methods::EXEC_CANCEL, &ExecCancelParams { build_id })
                            .await;
                    }
                    let _ = self.ws.close(None).await;
                    bail!("build cancelled by Ctrl-C");
                }
                frame = self.ws.next() => {
                    let Some(frame) = frame else {
                        bail!("WebSocket closed while build was running");
                    };
                    match frame? {
                        Message::Text(text) => match JsonRpcMessage::parse_str(text.as_str())? {
                            JsonRpcMessage::Notification(notif) => {
                                if notif.method == methods::EXEC_OUTPUT
                                    && let Ok(out) =
                                        serde_json::from_value::<ExecOutputParams>(notif.params)
                                {
                                    active_build_id = Some(out.build_id);
                                    on_output(out.stream, &out.text);
                                }
                            }
                            JsonRpcMessage::Response(resp) => {
                                return decode_response(resp, req_id);
                            }
                            JsonRpcMessage::Request(_) => {}
                        },
                        Message::Ping(p) => {
                            self.ws.send(Message::Pong(p)).await?;
                        }
                        Message::Close(_) => bail!("server closed WebSocket during build"),
                        _ => {}
                    }
                }
            }
        }
    }

    pub async fn download_artifact(
        &mut self,
        workspace_id: &WorkspaceId,
        rel_path: &RelPath,
        dest: &Path,
    ) -> Result<ArtifactGetResult> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_path = dest.with_extension("cargo-cloud.tmp");
        let mut file = File::create(&tmp_path)?;
        let mut hasher = blake3::Hasher::new();

        let stream_id = self.alloc_stream_id();
        let req_id = self
            .send_request(
                methods::ARTIFACT_GET,
                &ArtifactGetParams {
                    workspace_id: workspace_id.clone(),
                    path: rel_path.clone(),
                    stream_id,
                },
            )
            .await?;

        let result: ArtifactGetResult = loop {
            let Some(frame) = self.ws.next().await else {
                let _ = fs::remove_file(&tmp_path);
                bail!("WebSocket closed during artifact download");
            };
            match frame? {
                Message::Binary(bytes) => {
                    let decoded = BinaryFrame::decode(&bytes)?;
                    if decoded.kind == FrameKind::ArtifactChunk && decoded.stream_id == stream_id {
                        file.write_all(&decoded.payload)?;
                        hasher.update(&decoded.payload);
                    }
                }
                Message::Text(text) => match JsonRpcMessage::parse_str(text.as_str())? {
                    JsonRpcMessage::Response(resp) => {
                        match decode_response::<ArtifactGetResult>(resp, req_id) {
                            Ok(r) => break r,
                            Err(e) => {
                                let _ = fs::remove_file(&tmp_path);
                                return Err(e);
                            }
                        }
                    }
                    JsonRpcMessage::Notification(_) | JsonRpcMessage::Request(_) => {}
                },
                Message::Ping(p) => {
                    self.ws.send(Message::Pong(p)).await?;
                }
                Message::Close(_) => {
                    let _ = fs::remove_file(&tmp_path);
                    bail!("server closed WebSocket during artifact download");
                }
                _ => {}
            }
        };

        file.flush()?;
        drop(file);

        let actual = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        if actual != result.hash {
            let _ = fs::remove_file(&tmp_path);
            bail!(
                "artifact hash mismatch for {}: expected {}, got {}",
                rel_path,
                result.hash,
                actual
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = if result.mode & 0o111 != 0 {
                0o755
            } else {
                0o644
            };
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(mode))?;
        }
        fs::rename(&tmp_path, dest)?;
        Ok(result)
    }

    /// Download a remote workspace artifact directly into memory, verifying its BLAKE3 hash.
    pub async fn download_artifact_bytes(
        &mut self,
        workspace_id: &WorkspaceId,
        rel_path: &RelPath,
    ) -> Result<(Vec<u8>, ArtifactGetResult)> {
        let mut out = Vec::new();
        let mut hasher = blake3::Hasher::new();

        let stream_id = self.alloc_stream_id();
        let req_id = self
            .send_request(
                methods::ARTIFACT_GET,
                &ArtifactGetParams {
                    workspace_id: workspace_id.clone(),
                    path: rel_path.clone(),
                    stream_id,
                },
            )
            .await?;

        let result: ArtifactGetResult = loop {
            let Some(frame) = self.ws.next().await else {
                bail!("WebSocket closed during artifact download");
            };
            match frame? {
                Message::Binary(bytes) => {
                    let decoded = BinaryFrame::decode(&bytes)?;
                    if decoded.kind == FrameKind::ArtifactChunk && decoded.stream_id == stream_id {
                        out.extend_from_slice(&decoded.payload);
                        hasher.update(&decoded.payload);
                    }
                }
                Message::Text(text) => match JsonRpcMessage::parse_str(text.as_str())? {
                    JsonRpcMessage::Response(resp) => {
                        break decode_response::<ArtifactGetResult>(resp, req_id)?;
                    }
                    JsonRpcMessage::Notification(_) | JsonRpcMessage::Request(_) => {}
                },
                Message::Ping(p) => {
                    self.ws.send(Message::Pong(p)).await?;
                }
                Message::Close(_) => bail!("server closed WebSocket during artifact download"),
                _ => {}
            }
        };

        let actual = ContentHash::from_bytes(*hasher.finalize().as_bytes());
        if actual != result.hash {
            bail!(
                "artifact hash mismatch for {}: expected {}, got {}",
                rel_path,
                result.hash,
                actual
            );
        }

        Ok((out, result))
    }
}

fn decode_response<R: DeserializeOwned>(resp: JsonRpcResponse, expected_id: u64) -> Result<R> {
    if resp.id != RequestId::Number(expected_id) {
        bail!(
            "unexpected JSON-RPC response id {:?} (expected {expected_id})",
            resp.id
        );
    }
    if let Some(err) = resp.error {
        bail!("remote error ({}): {}", err.code, err.message);
    }
    let val = resp
        .result
        .ok_or_else(|| anyhow!("JSON-RPC response missing result"))?;
    Ok(serde_json::from_value(val)?)
}

/// Execute any workspace build command remotely (Cargo, Vite, Go, etc.):
/// scan → diff → upload missing blobs → apply → exec.run → fetch artifacts.
pub async fn run_remote_exec(
    host: &HostConfig,
    cwd: &Path,
    req: RemoteExecRequest,
) -> Result<RemoteBuildSummary> {
    let cwd_canon = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let ws_root = find_workspace_root(&cwd_canon);
    let cwd_rel = cwd_canon
        .strip_prefix(&ws_root)
        .ok()
        .filter(|p| !p.as_os_str().is_empty())
        .map(RelPath::from_os_relative)
        .transpose()?;

    let scanned = scan_workspace(&ws_root)?;
    let mut rpc =
        RpcClient::connect_with_constraints(host, Some(&scanned.workspace_id), &req.constraints)
            .await?;
    let routed_to = rpc.routed_to().map(ToOwned::to_owned);
    if !req.capture_output
        && let Some(target) = &routed_to
    {
        eprintln!("cloudbuild: routed to {target}");
    }

    let target_peer_name = routed_to
        .as_deref()
        .map(|s| {
            let trimmed = s.trim_start_matches("direct:").trim_start_matches("node:");
            trimmed
                .split_whitespace()
                .next()
                .unwrap_or(trimmed)
                .to_owned()
        })
        .unwrap_or_else(|| "remote".to_owned());

    let direct_peer = rpc.direct_peer().cloned();
    let ssh_sync_enabled = std::env::var("CLOUDBUILD_SSH_SYNC")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or_else(|_| {
            Config::load()
                .ok()
                .and_then(|c| c.sync)
                .map(|s| s.ssh)
                .unwrap_or(false)
        });

    let mut uploaded_blobs = 0usize;
    let mut ssh_remote_src: Option<String> = None;

    // LAN Fast-Path 1: optional native `rsync -az` over SSH (when `sync.ssh = true` & passwordless SSH works).
    if ssh_sync_enabled
        && let Some(peer) = &direct_peer
        && let Some((remote_src, xfer_bytes, elapsed_ms)) =
            try_ssh_rsync_push(peer, &scanned.workspace_id, &ws_root, &req.preserve_dirs).await
    {
        ssh_remote_src = Some(remote_src);
        emit_local_transfer(TransferRecord {
            id: format!(
                "rsync-up-{}-{}",
                scanned.workspace_id.as_str(),
                now_epoch_ms_client()
            ),
            ts_epoch_ms: 0,
            from: "local".to_owned(),
            to: peer.node_id.clone(),
            kind: "rsync-ssh".to_owned(),
            label: format!("{} (rsync/ssh)", scanned.workspace_id.as_str()),
            bytes: xfer_bytes,
            total_bytes: Some(xfer_bytes),
            duration_ms: elapsed_ms,
            status: "done".to_owned(),
        })
        .await;
    }

    if ssh_remote_src.is_none() {
        let diff = rpc
            .workspace_diff(&WorkspaceDiffParams {
                workspace_id: scanned.workspace_id.clone(),
                manifest: scanned.manifest.clone(),
            })
            .await?;

        uploaded_blobs = diff.missing_blobs.len();
        if uploaded_blobs > 0 {
            let total_sync_bytes: u64 = diff
                .missing_blobs
                .iter()
                .filter_map(|h| scanned.hash_to_path.get(h))
                .filter_map(|p| std::fs::metadata(p).ok().map(|m| m.len()))
                .sum();
            let xfer_id = format!(
                "sync-{}-{}",
                scanned.workspace_id.as_str(),
                now_epoch_ms_client()
            );
            let xfer_started = std::time::Instant::now();

            // LAN Fast-Path 2 (AUTOMATIC): single LZ4-compressed HTTP bulk upload (eliminates per-file RTTs!).
            let bulk_uploaded = if let Some(peer) = &direct_peer
                && (uploaded_blobs >= 2 || total_sync_bytes >= 32 * 1024)
            {
                let label = format!(
                    "{} ({uploaded_blobs} files, lz4)",
                    scanned.workspace_id.as_str()
                );
                emit_local_transfer_bg(TransferRecord {
                    id: xfer_id.clone(),
                    ts_epoch_ms: 0,
                    from: "local".to_owned(),
                    to: peer.node_id.clone(),
                    kind: "sync-lz4".to_owned(),
                    label: label.clone(),
                    bytes: 0,
                    total_bytes: Some(total_sync_bytes),
                    duration_ms: 0,
                    status: "active".to_owned(),
                });
                match try_direct_bulk_upload(peer, &diff.missing_blobs, &scanned.hash_to_path).await
                {
                    Ok(wire_bytes) => {
                        emit_local_transfer(TransferRecord {
                            id: xfer_id.clone(),
                            ts_epoch_ms: 0,
                            from: "local".to_owned(),
                            to: peer.node_id.clone(),
                            kind: "sync-lz4".to_owned(),
                            label: format!(
                                "{} ({uploaded_blobs} files, {} wire)",
                                scanned.workspace_id.as_str(),
                                fmt_bytes_short(wire_bytes)
                            ),
                            bytes: total_sync_bytes,
                            total_bytes: Some(total_sync_bytes),
                            duration_ms: xfer_started.elapsed().as_millis() as u64,
                            status: "done".to_owned(),
                        })
                        .await;
                        true
                    }
                    Err(_) => false,
                }
            } else {
                false
            };

            // Cloud / WAN Fast-Path 3 (AUTOMATIC): parallel presigned R2 URL LZ4 packs
            // (eliminates slow WebSocket file streaming completely!).
            let bulk_uploaded =
                if !bulk_uploaded && (uploaded_blobs >= 2 || total_sync_bytes >= 32 * 1024) {
                    match try_presigned_pack_upload(
                        host,
                        &mut rpc,
                        &scanned.workspace_id,
                        &target_peer_name,
                        &diff.missing_blobs,
                        &scanned.hash_to_path,
                        total_sync_bytes,
                        &xfer_id,
                    )
                    .await
                    {
                        Ok(true) => true,
                        Ok(false) | Err(_) => false,
                    }
                } else {
                    bulk_uploaded
                };

            if !bulk_uploaded {
                let label = format!("{} ({uploaded_blobs} files)", scanned.workspace_id.as_str());
                emit_local_transfer_bg(TransferRecord {
                    id: xfer_id.clone(),
                    ts_epoch_ms: 0,
                    from: "local".to_owned(),
                    to: target_peer_name.clone(),
                    kind: "sync".to_owned(),
                    label: label.clone(),
                    bytes: 0,
                    total_bytes: Some(total_sync_bytes),
                    duration_ms: 0,
                    status: "active".to_owned(),
                });

                let mut sent_bytes: u64 = 0;
                let mut last_emit = std::time::Instant::now();
                for hash in &diff.missing_blobs {
                    let local_path = scanned
                        .hash_to_path
                        .get(hash)
                        .with_context(|| format!("missing local file for hash {hash}"))?;
                    let flen = std::fs::metadata(local_path).map(|m| m.len()).unwrap_or(0);
                    rpc.put_blob(*hash, local_path).await?;
                    sent_bytes = sent_bytes.saturating_add(flen);
                    if last_emit.elapsed() >= std::time::Duration::from_millis(250) {
                        last_emit = std::time::Instant::now();
                        emit_local_transfer_bg(TransferRecord {
                            id: xfer_id.clone(),
                            ts_epoch_ms: 0,
                            from: "local".to_owned(),
                            to: target_peer_name.clone(),
                            kind: "sync".to_owned(),
                            label: label.clone(),
                            bytes: sent_bytes,
                            total_bytes: Some(total_sync_bytes),
                            duration_ms: xfer_started.elapsed().as_millis() as u64,
                            status: "active".to_owned(),
                        });
                    }
                }
                emit_local_transfer(TransferRecord {
                    id: xfer_id,
                    ts_epoch_ms: 0,
                    from: "local".to_owned(),
                    to: target_peer_name.clone(),
                    kind: "sync".to_owned(),
                    label,
                    bytes: sent_bytes,
                    total_bytes: Some(total_sync_bytes),
                    duration_ms: xfer_started.elapsed().as_millis() as u64,
                    status: "done".to_owned(),
                })
                .await;
            }
        }

        let _applied = rpc
            .workspace_apply(&WorkspaceApplyParams {
                workspace_id: scanned.workspace_id.clone(),
                manifest: scanned.manifest,
                preserve_dirs: req.preserve_dirs,
            })
            .await?;
    }

    let color = if req.capture_output {
        ColorMode::Never
    } else if std::io::stderr().is_terminal() {
        ColorMode::Always
    } else {
        ColorMode::Auto
    };

    let mut env = BTreeMap::new();
    for key in ["RUSTFLAGS", "CARGO_PROFILE_RELEASE_DEBUG", "RUST_LOG"] {
        if let Ok(val) = std::env::var(key) {
            env.insert(key.to_owned(), val);
        }
    }

    let mut captured_stdout = String::new();
    let mut captured_stderr = String::new();
    let capture = req.capture_output;

    let requested_artifact_dirs = req.artifact_dirs.clone();
    let exec_result = rpc
        .exec_run(
            &ExecRunParams {
                workspace_id: scanned.workspace_id.clone(),
                program: req.program,
                args: req.args,
                env,
                color,
                cwd_rel,
                fetch_artifacts: req.fetch_artifacts,
                artifact_dirs: req.artifact_dirs,
            },
            |stream, text| {
                if capture {
                    match stream {
                        OutputStream::Stdout => captured_stdout.push_str(text),
                        OutputStream::Stderr => captured_stderr.push_str(text),
                    }
                } else {
                    match stream {
                        OutputStream::Stdout => {
                            let _ = std::io::stdout().write_all(text.as_bytes());
                            let _ = std::io::stdout().flush();
                        }
                        OutputStream::Stderr => {
                            let _ = std::io::stderr().write_all(text.as_bytes());
                            let _ = std::io::stderr().flush();
                        }
                    }
                }
            },
        )
        .await?;

    let mut fetched_artifacts = Vec::new();
    if exec_result.exit_code == 0 && req.fetch_artifacts && !exec_result.artifacts.is_empty() {
        let total_art_bytes: u64 = exec_result.artifacts.iter().map(|a| a.len).sum();
        let xfer_id = format!(
            "art-{}-{}",
            scanned.workspace_id.as_str(),
            now_epoch_ms_client()
        );
        let xfer_started = std::time::Instant::now();

        let mut downloaded_fast = false;
        if let (Some(peer), Some(remote_src)) = (&direct_peer, &ssh_remote_src)
            && !requested_artifact_dirs.is_empty()
            && let Some(elapsed_ms) =
                try_ssh_rsync_pull(peer, remote_src, &ws_root, &requested_artifact_dirs).await
        {
            for art in &exec_result.artifacts {
                fetched_artifacts.push(art.path.clone());
            }
            emit_local_transfer(TransferRecord {
                id: xfer_id.clone(),
                ts_epoch_ms: 0,
                from: peer.node_id.clone(),
                to: "local".to_owned(),
                kind: "rsync-ssh".to_owned(),
                label: format!(
                    "{} ({} artifacts, rsync/ssh)",
                    scanned.workspace_id.as_str(),
                    exec_result.artifacts.len()
                ),
                bytes: total_art_bytes,
                total_bytes: Some(total_art_bytes),
                duration_ms: elapsed_ms,
                status: "done".to_owned(),
            })
            .await;
            downloaded_fast = true;
        }

        if !downloaded_fast && let Some(peer) = &direct_peer {
            let mut mode_map = std::collections::HashMap::new();
            let mut art_paths: Vec<RelPath> = Vec::new();
            for a in &exec_result.artifacts {
                if a.is_dir || a.symlink_target.is_some() {
                    continue;
                }
                let local_dest = a.path.join_under(&ws_root);
                if local_file_matches_artifact(&local_dest, &a.hash, a.len) {
                    fetched_artifacts.push(a.path.clone());
                    continue;
                }
                mode_map.insert(a.path.as_str().to_owned(), a.mode);
                art_paths.push(a.path.clone());
            }

            if art_paths.is_empty() {
                downloaded_fast = true;
            } else {
                let label = format!(
                    "{} ({} artifacts, lz4)",
                    scanned.workspace_id.as_str(),
                    art_paths.len()
                );
                emit_local_transfer_bg(TransferRecord {
                    id: xfer_id.clone(),
                    ts_epoch_ms: 0,
                    from: peer.node_id.clone(),
                    to: "local".to_owned(),
                    kind: "artifact-lz4".to_owned(),
                    label: label.clone(),
                    bytes: 0,
                    total_bytes: Some(total_art_bytes),
                    duration_ms: 0,
                    status: "active".to_owned(),
                });
                if let Ok((written_paths, raw_bytes, wire_bytes)) = try_direct_bulk_download(
                    peer,
                    &scanned.workspace_id,
                    &art_paths,
                    &mode_map,
                    &ws_root,
                )
                .await
                    && written_paths.len() == art_paths.len()
                {
                    fetched_artifacts.extend(written_paths);
                    emit_local_transfer(TransferRecord {
                        id: xfer_id.clone(),
                        ts_epoch_ms: 0,
                        from: peer.node_id.clone(),
                        to: "local".to_owned(),
                        kind: "artifact-lz4".to_owned(),
                        label: format!(
                            "{} ({} artifacts, {} wire)",
                            scanned.workspace_id.as_str(),
                            fetched_artifacts.len(),
                            fmt_bytes_short(wire_bytes)
                        ),
                        bytes: raw_bytes,
                        total_bytes: Some(total_art_bytes),
                        duration_ms: xfer_started.elapsed().as_millis() as u64,
                        status: "done".to_owned(),
                    })
                    .await;
                    downloaded_fast = true;
                }
            }
        }

        if !downloaded_fast {
            let label = format!(
                "{} ({} artifacts)",
                scanned.workspace_id.as_str(),
                exec_result.artifacts.len()
            );
            emit_local_transfer_bg(TransferRecord {
                id: xfer_id.clone(),
                ts_epoch_ms: 0,
                from: target_peer_name.clone(),
                to: "local".to_owned(),
                kind: "artifact".to_owned(),
                label: label.clone(),
                bytes: 0,
                total_bytes: Some(total_art_bytes),
                duration_ms: 0,
                status: "active".to_owned(),
            });
            let mut recvd_bytes: u64 = 0;
            for art in &exec_result.artifacts {
                if art.is_dir {
                    let dest = art.path.join_under(&ws_root);
                    let _ = std::fs::create_dir_all(&dest);
                    continue;
                }
                if art.symlink_target.is_some() {
                    continue;
                }
                let dest = art.path.join_under(&ws_root);
                rpc.download_artifact(&scanned.workspace_id, &art.path, &dest)
                    .await?;
                recvd_bytes = recvd_bytes.saturating_add(art.len);
                fetched_artifacts.push(art.path.clone());
            }
            emit_local_transfer(TransferRecord {
                id: xfer_id,
                ts_epoch_ms: 0,
                from: target_peer_name,
                to: "local".to_owned(),
                kind: "artifact".to_owned(),
                label,
                bytes: recvd_bytes,
                total_bytes: Some(total_art_bytes),
                duration_ms: xfer_started.elapsed().as_millis() as u64,
                status: "done".to_owned(),
            })
            .await;
        }
    }

    rpc.close().await;

    Ok(RemoteBuildSummary {
        exit_code: exec_result.exit_code,
        duration_ms: exec_result.duration_ms,
        uploaded_blobs,
        fetched_artifacts,
        routed_to,
        stdout: capture.then_some(captured_stdout),
        stderr: capture.then_some(captured_stderr),
    })
}

/// Convenience wrapper for Cargo builds using `run_remote_exec`.
pub async fn run_remote_cargo(
    host: &HostConfig,
    cwd: &Path,
    args: Vec<String>,
    fetch_artifacts: bool,
) -> Result<RemoteBuildSummary> {
    run_remote_cargo_with_constraints(
        host,
        cwd,
        args,
        fetch_artifacts,
        RouteConstraints::default(),
    )
    .await
}

pub async fn run_remote_cargo_with_constraints(
    host: &HostConfig,
    cwd: &Path,
    args: Vec<String>,
    fetch_artifacts: bool,
    constraints: RouteConstraints,
) -> Result<RemoteBuildSummary> {
    run_remote_cargo_with_options(host, cwd, args, fetch_artifacts, constraints, false).await
}

pub async fn run_remote_cargo_with_options(
    host: &HostConfig,
    cwd: &Path,
    args: Vec<String>,
    fetch_artifacts: bool,
    constraints: RouteConstraints,
    capture_output: bool,
) -> Result<RemoteBuildSummary> {
    run_remote_exec(
        host,
        cwd,
        RemoteExecRequest {
            program: "cargo".to_owned(),
            args,
            fetch_artifacts,
            preserve_dirs: Vec::new(),
            artifact_dirs: Vec::new(),
            constraints,
            capture_output,
        },
    )
    .await
}

/// Fetch live and historical mesh nodes from `GET /mesh/nodes` on a Mesh Hub.
pub async fn fetch_mesh_nodes(host: &HostConfig) -> Result<NodesListResponse> {
    let base = host.http_base_url()?;
    let url = format!("{base}/mesh/nodes");
    let uri: http::Uri = url
        .parse()
        .with_context(|| format!("invalid mesh nodes URL {url:?}"))?;
    let scheme = uri.scheme_str().unwrap_or("https");
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow!("missing host in URL {url:?}"))?;
    let host_str = authority.host().to_string();
    let port = authority
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });

    let tcp = TcpStream::connect((host_str.as_str(), port))
        .await
        .with_context(|| format!("connecting to {host_str}:{port}"))?;

    let mut req_builder = http::Request::builder()
        .method(http::Method::GET)
        .uri(
            uri.path_and_query()
                .map(|p| p.as_str())
                .unwrap_or("/mesh/nodes"),
        )
        .header(http::header::HOST, authority.as_str())
        .header(http::header::ACCEPT, "application/json");

    if let Some(token) = host.resolved_token() {
        req_builder = req_builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(id) = &host.cf_access_client_id {
        req_builder = req_builder.header("CF-Access-Client-Id", id.as_str());
    }
    if let Some(secret) = &host.cf_access_client_secret {
        req_builder = req_builder.header("CF-Access-Client-Secret", secret.as_str());
    }

    let request = req_builder.body(Empty::<Bytes>::new())?;

    let resp = if scheme == "https" {
        let connector = native_tls::TlsConnector::new()?;
        let tls = tokio_native_tls::TlsConnector::from(connector)
            .connect(&host_str, tcp)
            .await
            .with_context(|| format!("TLS handshake with {host_str}"))?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(request).await?
    } else {
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(request).await?
    };

    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        let body = String::from_utf8_lossy(&bytes);
        bail!("GET {url} returned HTTP {status}: {}", body.trim());
    }
    serde_json::from_slice(&bytes).with_context(|| format!("parsing JSON from {url}"))
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct MeshProbeNodeReport {
    pub node_id: String,
    pub cached: bool,
    pub results: Vec<cloudbuild_protocol::ProbeOutcome>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct MeshProbeResponse {
    pub probed_nodes: usize,
    pub cached_nodes: usize,
    pub reports: Vec<MeshProbeNodeReport>,
}

/// Dispatch dynamic capability probes across online mesh nodes via `POST /mesh/probe`.
pub async fn probe_mesh_nodes(
    host: &HostConfig,
    probes: &[cloudbuild_protocol::CapabilityProbe],
    nodes: Option<&[String]>,
    force: bool,
) -> Result<MeshProbeResponse> {
    let base = host.http_base_url()?;
    let url = format!("{base}/mesh/probe");
    let uri: http::Uri = url
        .parse()
        .with_context(|| format!("invalid mesh probe URL {url:?}"))?;
    let scheme = uri.scheme_str().unwrap_or("https");
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow!("missing host in URL {url:?}"))?;
    let host_str = authority.host().to_string();
    let port = authority
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });

    let payload = serde_json::to_vec(&serde_json::json!({
        "probes": probes,
        "nodes": nodes,
        "force": force,
    }))?;

    let tcp = TcpStream::connect((host_str.as_str(), port))
        .await
        .with_context(|| format!("connecting to {host_str}:{port}"))?;

    let mut req_builder = http::Request::builder()
        .method(http::Method::POST)
        .uri(
            uri.path_and_query()
                .map(|p| p.as_str())
                .unwrap_or("/mesh/probe"),
        )
        .header(http::header::HOST, authority.as_str())
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::ACCEPT, "application/json");

    if let Some(token) = host.resolved_token() {
        req_builder = req_builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(id) = &host.cf_access_client_id {
        req_builder = req_builder.header("CF-Access-Client-Id", id.as_str());
    }
    if let Some(secret) = &host.cf_access_client_secret {
        req_builder = req_builder.header("CF-Access-Client-Secret", secret.as_str());
    }

    let request = req_builder.body(Full::new(Bytes::from(payload)))?;
    let resp = if scheme == "https" {
        let connector = native_tls::TlsConnector::new()?;
        let tls = tokio_native_tls::TlsConnector::from(connector)
            .connect(&host_str, tcp)
            .await
            .with_context(|| format!("TLS handshake with {host_str}"))?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(request).await?
    } else {
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(request).await?
    };

    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        let body = String::from_utf8_lossy(&bytes);
        bail!("POST {url} returned HTTP {status}: {}", body.trim());
    }
    serde_json::from_slice(&bytes).with_context(|| format!("parsing JSON from {url}"))
}

fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        }
    }
    out
}

fn now_epoch_ms_client() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn fmt_bytes_short(b: u64) -> String {
    if b >= 1024 * 1024 {
        format!("{:.1}MB", b as f64 / (1024.0 * 1024.0))
    } else if b >= 1024 {
        format!("{:.1}KB", b as f64 / 1024.0)
    } else {
        format!("{b}B")
    }
}

async fn direct_http_call(
    peer: &DirectHttpPeer,
    method: hyper::Method,
    path: &str,
    content_type: Option<&str>,
    body: Bytes,
) -> Result<Bytes> {
    let url = format!("{}{}", peer.base_url.trim_end_matches('/'), path);
    let uri: hyper::Uri = url.parse().with_context(|| format!("invalid URL {url}"))?;
    let host_str = uri
        .host()
        .ok_or_else(|| anyhow!("missing host in {url}"))?
        .to_owned();
    let is_https = uri.scheme_str() == Some("https");
    let port = uri.port_u16().unwrap_or(if is_https { 443 } else { 80 });
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host_str}:{port}"));
    let pq = uri.path_and_query().map(|x| x.as_str()).unwrap_or(path);

    let mut req_builder = hyper::Request::builder()
        .method(method)
        .uri(pq)
        .header(hyper::header::HOST, &authority)
        .header(
            hyper::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", peer.token))?,
        );
    if let Some(ct) = content_type {
        req_builder = req_builder.header(hyper::header::CONTENT_TYPE, ct);
    }
    let req = req_builder.body(Full::new(body))?;

    let tcp = TcpStream::connect((host_str.as_str(), port))
        .await
        .with_context(|| format!("connecting to LAN peer {host_str}:{port}"))?;
    let resp = if is_https {
        let connector = native_tls::TlsConnector::new()?;
        let connector = tokio_native_tls::TlsConnector::from(connector);
        let tls = connector.connect(&host_str, tcp).await?;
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
    let bytes = resp.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        bail!(
            "LAN peer {url} returned HTTP {status}: {}",
            String::from_utf8_lossy(&bytes).trim()
        );
    }
    Ok(bytes)
}

async fn try_direct_bulk_upload(
    peer: &DirectHttpPeer,
    missing_blobs: &[ContentHash],
    hash_to_path: &BTreeMap<ContentHash, std::path::PathBuf>,
) -> Result<u64> {
    let pairs: Vec<(ContentHash, std::path::PathBuf)> = missing_blobs
        .iter()
        .map(|h| {
            hash_to_path
                .get(h)
                .map(|p| (*h, p.clone()))
                .ok_or_else(|| anyhow!("missing local file for hash {h}"))
        })
        .collect::<Result<Vec<_>>>()?;

    let compressed = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
        for (hash, path) in pairs {
            let data = std::fs::read(&path)
                .with_context(|| format!("reading {} for LAN bulk sync", path.display()))?;
            enc.write_all(hash.as_bytes())?;
            enc.write_all(&(data.len() as u64).to_le_bytes())?;
            enc.write_all(&data)?;
        }
        Ok(enc.finish()?)
    })
    .await??;

    let wire_len = compressed.len() as u64;
    let _ = direct_http_call(
        peer,
        hyper::Method::POST,
        "/direct/blobs",
        Some("application/x-cloudbuild-blobs-lz4"),
        Bytes::from(compressed),
    )
    .await?;
    Ok(wire_len)
}

fn local_file_matches_artifact(
    path: &Path,
    expected_hash: &ContentHash,
    expected_len: u64,
) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.is_file() || meta.len() != expected_len {
        return false;
    }
    matches!(cloudbuild_sync::hash_file(path), Ok((h, l)) if h == *expected_hash && l == expected_len)
}

async fn try_direct_bulk_download(
    peer: &DirectHttpPeer,
    workspace_id: &WorkspaceId,
    paths: &[RelPath],
    modes: &std::collections::HashMap<String, u32>,
    ws_root: &Path,
) -> Result<(Vec<RelPath>, u64, u64)> {
    #[derive(Serialize)]
    struct Req<'a> {
        workspace_id: &'a str,
        paths: Vec<&'a str>,
    }
    let body = serde_json::to_vec(&Req {
        workspace_id: workspace_id.as_str(),
        paths: paths.iter().map(RelPath::as_str).collect(),
    })?;

    let compressed = direct_http_call(
        peer,
        hyper::Method::POST,
        "/direct/artifacts",
        Some("application/json"),
        Bytes::from(body),
    )
    .await?;
    let wire_bytes = compressed.len() as u64;
    let root = ws_root.to_path_buf();
    let mode_map = modes.clone();

    let (written, raw_bytes) =
        tokio::task::spawn_blocking(move || -> Result<(Vec<RelPath>, u64)> {
            let mut dec = lz4_flex::frame::FrameDecoder::new(std::io::Cursor::new(compressed));
            let mut written = Vec::new();
            let mut total_raw = 0u64;
            let mut plen_buf = [0u8; 4];
            let mut flen_buf = [0u8; 8];
            loop {
                match dec.read(&mut plen_buf[..1])? {
                    0 => break,
                    _ => dec.read_exact(&mut plen_buf[1..])?,
                }
                let plen = u32::from_le_bytes(plen_buf) as usize;
                let mut pbuf = vec![0u8; plen];
                dec.read_exact(&mut pbuf)?;
                let path_str = String::from_utf8(pbuf)?;
                let rel = RelPath::parse(&path_str)?;
                dec.read_exact(&mut flen_buf)?;
                let flen = u64::from_le_bytes(flen_buf);
                let mut fbuf = vec![0u8; flen as usize];
                dec.read_exact(&mut fbuf)?;
                let dest = rel.join_under(&root);
                if let Some(parent) = dest.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                // Write atomically via a fresh sibling temp file + rename so macOS AMFI / kernel
                // vnode code-signature caches never reject an in-place overwritten Mach-O binary.
                let tmp = dest.with_file_name(format!(
                    ".{}.cb-tmp-{}",
                    dest.file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("artifact"),
                    std::process::id()
                ));
                std::fs::write(&tmp, &fbuf)?;
                #[cfg(unix)]
                if let Some(&mode) = mode_map.get(rel.as_str()) {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode));
                }
                std::fs::rename(&tmp, &dest)?;
                total_raw = total_raw.saturating_add(flen);
                written.push(rel);
            }
            Ok((written, total_raw))
        })
        .await??;

    Ok((written, raw_bytes, wire_bytes))
}

async fn try_ssh_rsync_push(
    peer: &DirectHttpPeer,
    workspace_id: &WorkspaceId,
    ws_root: &Path,
    preserve_dirs: &[RelPath],
) -> Option<(String, u64, u64)> {
    #[derive(Deserialize)]
    struct DirectInfo {
        workspaces_dir: String,
    }
    let info_bytes = direct_http_call(peer, hyper::Method::GET, "/direct/info", None, Bytes::new())
        .await
        .ok()?;
    let info: DirectInfo = serde_json::from_slice(&info_bytes).ok()?;
    let remote_src = format!(
        "{}/{}/src",
        info.workspaces_dir.trim_end_matches('/'),
        workspace_id.as_str()
    );
    let ssh_host = peer.node_id.clone();
    let local_src = format!("{}/", ws_root.display());
    let preserve: Vec<String> = preserve_dirs
        .iter()
        .map(|p| p.as_str().to_owned())
        .collect();
    let remote_src_clone = remote_src.clone();

    let started = std::time::Instant::now();
    let ok = tokio::task::spawn_blocking(move || -> Option<u64> {
        let mk = std::process::Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=2",
                &ssh_host,
                &format!("mkdir -p '{}'", remote_src_clone.replace('\'', "'\\''")),
            ])
            .status()
            .ok()?;
        if !mk.success() {
            return None;
        }
        let mut cmd = std::process::Command::new("rsync");
        cmd.args([
            "-az",
            "--delete",
            "--stats",
            "-e",
            "ssh -o BatchMode=yes -o ConnectTimeout=2",
            "--exclude",
            ".git",
            "--exclude",
            "target",
        ]);
        for p in &preserve {
            cmd.args(["--exclude", p]);
        }
        cmd.arg(&local_src)
            .arg(format!("{ssh_host}:{remote_src_clone}/"));
        let out = cmd.output().ok()?;
        if !out.status.success() {
            return None;
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        let bytes = parse_rsync_transferred_bytes(&stdout).unwrap_or(0);
        Some(bytes)
    })
    .await
    .ok()
    .flatten()?;

    Some((remote_src, ok, started.elapsed().as_millis() as u64))
}

async fn try_ssh_rsync_pull(
    peer: &DirectHttpPeer,
    remote_src: &str,
    ws_root: &Path,
    artifact_dirs: &[RelPath],
) -> Option<u64> {
    let ssh_host = peer.node_id.clone();
    let remote_base = remote_src.to_owned();
    let root = ws_root.to_path_buf();
    let dirs: Vec<String> = artifact_dirs
        .iter()
        .map(|d| d.as_str().to_owned())
        .collect();
    let started = std::time::Instant::now();
    let ok = tokio::task::spawn_blocking(move || -> bool {
        for d in dirs {
            let local_dest = root.join(&d);
            if std::fs::create_dir_all(&local_dest).is_err() {
                return false;
            }
            let status = std::process::Command::new("rsync")
                .args([
                    "-az",
                    "-e",
                    "ssh -o BatchMode=yes -o ConnectTimeout=2",
                    &format!("{ssh_host}:{remote_base}/{d}/"),
                    &format!("{}/", local_dest.display()),
                ])
                .status();
            if !matches!(status, Ok(s) if s.success()) {
                return false;
            }
        }
        true
    })
    .await
    .ok()?;
    if ok {
        Some(started.elapsed().as_millis() as u64)
    } else {
        None
    }
}

fn parse_rsync_transferred_bytes(stats: &str) -> Option<u64> {
    for line in stats.lines() {
        if let Some(rest) = line.strip_prefix("Total transferred file size:") {
            let digits: String = rest.chars().filter(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u64>() {
                return Some(n);
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Cloud / WAN Bulk Sync via Presigned R2 URLs (LZ4-compressed parallel packs)
// ---------------------------------------------------------------------------

const PRESIGN_PACK_TARGET_RAW_BYTES: usize = 8 * 1024 * 1024; // ~8 MiB raw -> ~2 MiB LZ4 wire per pack
const PRESIGN_UPLOAD_CONCURRENCY: usize = 6;

struct PreparedPack {
    hash: String,
    lz4_bytes: Vec<u8>,
    raw_bytes: u64,
    blob_count: usize,
}

#[derive(Deserialize)]
struct PresignResponse {
    packs: Vec<PresignedPackEntry>,
}

#[derive(Deserialize)]
struct PresignedPackEntry {
    hash: String,
    already_present: bool,
    put_url: Option<String>,
    get_url: String,
}

async fn http_request_url(
    method: hyper::Method,
    url: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Result<(u16, Bytes)> {
    let uri: hyper::Uri = url.parse().with_context(|| format!("invalid URL {url}"))?;
    let scheme = uri.scheme_str().unwrap_or("https");
    let host = uri.host().context("URL missing host")?.to_owned();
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

    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(&pq)
        .header(hyper::header::HOST, &authority)
        .header(hyper::header::CONTENT_LENGTH, body.len());
    for (k, v) in headers {
        builder = builder.header(*k, v.as_str());
    }
    let req = builder.body(Full::new(Bytes::from(body)))?;

    let tcp = TcpStream::connect((host.as_str(), port))
        .await
        .with_context(|| format!("connecting to {host}:{port}"))?;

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

    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await?.to_bytes();
    Ok((status, bytes))
}

#[allow(clippy::too_many_arguments)]
async fn try_presigned_pack_upload(
    host: &HostConfig,
    rpc: &mut RpcClient,
    workspace_id: &WorkspaceId,
    target_peer_name: &str,
    missing: &[ContentHash],
    hash_to_path: &BTreeMap<ContentHash, std::path::PathBuf>,
    total_raw_bytes: u64,
    xfer_id: &str,
) -> Result<bool> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::Semaphore;

    let started = std::time::Instant::now();
    let base_url = host.http_base_url()?;
    let missing_owned: Vec<(ContentHash, std::path::PathBuf)> = missing
        .iter()
        .filter_map(|h| hash_to_path.get(h).map(|p| (*h, p.clone())))
        .collect();
    if missing_owned.len() != missing.len() {
        return Ok(false);
    }

    // 1. Pack missing blobs into ~8 MiB raw LZ4-compressed packs in a blocking thread.
    let packs: Vec<PreparedPack> =
        tokio::task::spawn_blocking(move || -> Result<Vec<PreparedPack>> {
            let mut out = Vec::new();
            let mut cur_entries: Vec<(ContentHash, Vec<u8>)> = Vec::new();
            let mut cur_raw = 0usize;

            let flush = |entries: &mut Vec<(ContentHash, Vec<u8>)>,
                         raw_acc: &mut usize,
                         out: &mut Vec<PreparedPack>| {
                if entries.is_empty() {
                    return;
                }
                let blob_count = entries.len();
                let raw_bytes = *raw_acc as u64;
                let mut raw = Vec::with_capacity(4 + blob_count * 36 + *raw_acc);
                raw.extend_from_slice(&(blob_count as u32).to_le_bytes());
                for (h, bytes) in entries.drain(..) {
                    raw.extend_from_slice(h.as_bytes());
                    raw.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    raw.extend_from_slice(&bytes);
                }
                *raw_acc = 0;
                let lz4_bytes = lz4_flex::compress_prepend_size(&raw);
                let hash = blake3::hash(&lz4_bytes).to_hex().to_string();
                out.push(PreparedPack {
                    hash,
                    lz4_bytes,
                    raw_bytes,
                    blob_count,
                });
            };

            for (h, path) in missing_owned {
                let bytes = std::fs::read(&path)
                    .with_context(|| format!("reading {} for pack", path.display()))?;
                if !cur_entries.is_empty() && cur_raw + bytes.len() > PRESIGN_PACK_TARGET_RAW_BYTES
                {
                    flush(&mut cur_entries, &mut cur_raw, &mut out);
                }
                cur_raw += bytes.len();
                cur_entries.push((h, bytes));
            }
            flush(&mut cur_entries, &mut cur_raw, &mut out);
            Ok(out)
        })
        .await??;

    if packs.is_empty() {
        return Ok(true);
    }

    // 2. Ask the hub for presigned PUT + GET URLs (and R2 dedupe hits!) in one round-trip.
    let presign_url = format!("{base_url}/sync/presign");
    let req_body = serde_json::to_vec(&serde_json::json!({
        "packs": packs.iter().map(|p| serde_json::json!({ "hash": p.hash })).collect::<Vec<_>>()
    }))?;
    let mut auth_headers: Vec<(&str, String)> =
        vec![("content-type", "application/json".to_owned())];
    if let Some(tok) = host.resolved_token() {
        auth_headers.push(("authorization", format!("Bearer {tok}")));
    }
    if let Some(id) = &host.cf_access_client_id {
        auth_headers.push(("cf-access-client-id", id.clone()));
    }
    if let Some(sec) = &host.cf_access_client_secret {
        auth_headers.push(("cf-access-client-secret", sec.clone()));
    }
    let (status, resp_bytes) =
        http_request_url(hyper::Method::POST, &presign_url, &auth_headers, req_body).await?;
    if status != 200 {
        return Ok(false);
    }
    let presigned: PresignResponse = serde_json::from_slice(&resp_bytes)?;
    if presigned.packs.len() != packs.len() {
        return Ok(false);
    }

    let total_packs = packs.len();
    let total_wire: u64 = packs.iter().map(|p| p.lz4_bytes.len() as u64).sum();
    let r2_hits = presigned.packs.iter().filter(|p| p.already_present).count();

    emit_local_transfer_bg(TransferRecord {
        id: xfer_id.to_owned(),
        ts_epoch_ms: 0,
        from: "local".to_owned(),
        to: "r2".to_owned(),
        kind: "sync-r2".to_owned(),
        label: format!(
            "{} ({} files · {} packs, {} wire)",
            workspace_id.as_str(),
            missing.len(),
            total_packs,
            fmt_bytes_short(total_wire)
        ),
        bytes: 0,
        total_bytes: Some(total_raw_bytes),
        duration_ms: 0,
        status: "active".to_owned(),
    });

    // 3. Upload all non-cached packs 6-way in parallel straight to their presigned PUT URLs.
    let sem = Arc::new(Semaphore::new(PRESIGN_UPLOAD_CONCURRENCY));
    let done_raw = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    let mut pack_refs = Vec::with_capacity(total_packs);

    for (pack, signed) in packs.into_iter().zip(presigned.packs) {
        pack_refs.push(PackRef {
            hash: signed.hash,
            url: signed.get_url,
        });
        if signed.already_present {
            done_raw.fetch_add(pack.raw_bytes, Ordering::Relaxed);
            continue;
        }
        let Some(put_url) = signed.put_url else {
            return Ok(false);
        };
        let permit = Arc::clone(&sem).acquire_owned().await?;
        let done_counter = Arc::clone(&done_raw);
        let xid = xfer_id.to_owned();
        let ws_name = workspace_id.as_str().to_owned();
        let total_files = missing.len();
        let pack_raw = pack.raw_bytes;
        let _pack_blobs = pack.blob_count;
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let (st, body) = http_request_url(
                hyper::Method::PUT,
                &put_url,
                &[(
                    "content-type",
                    "application/x-cloudbuild-blobs-lz4".to_owned(),
                )],
                pack.lz4_bytes,
            )
            .await?;
            if !(200..300).contains(&st) {
                bail!(
                    "presigned PUT failed HTTP {st}: {}",
                    String::from_utf8_lossy(&body)
                );
            }
            let so_far = done_counter.fetch_add(pack_raw, Ordering::Relaxed) + pack_raw;
            emit_local_transfer_bg(TransferRecord {
                id: xid,
                ts_epoch_ms: 0,
                from: "local".to_owned(),
                to: "r2".to_owned(),
                kind: "sync-r2".to_owned(),
                label: format!(
                    "{ws_name} ({total_files} files · {total_packs} packs, {} wire)",
                    fmt_bytes_short(total_wire)
                ),
                bytes: so_far,
                total_bytes: Some(total_raw_bytes),
                duration_ms: started.elapsed().as_millis() as u64,
                status: "active".to_owned(),
            });
            Ok::<(), anyhow::Error>(())
        }));
    }

    for h in handles {
        h.await??;
    }

    // 4. Tell the remote container/agent to pull all packs directly from R2 in parallel!
    let fetch_res = rpc.fetch_packs(pack_refs).await;
    match fetch_res {
        Ok(_) => {
            emit_local_transfer(TransferRecord {
                id: xfer_id.to_owned(),
                ts_epoch_ms: 0,
                from: "local".to_owned(),
                to: format!("r2->{target_peer_name}"),
                kind: "sync-r2".to_owned(),
                label: format!(
                    "{} ({} files · {} packs, {} wire, {} r2-hit)",
                    workspace_id.as_str(),
                    missing.len(),
                    total_packs,
                    fmt_bytes_short(total_wire),
                    r2_hits
                ),
                bytes: total_raw_bytes,
                total_bytes: Some(total_raw_bytes),
                duration_ms: started.elapsed().as_millis() as u64,
                status: "done".to_owned(),
            })
            .await;
            Ok(true)
        }
        Err(_) => Ok(false),
    }
}
