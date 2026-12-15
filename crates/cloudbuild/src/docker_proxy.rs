//! Mesh Docker Proxy (`~/.cloudbuild/docker.sock` -> remote LAN peer `/direct/docker/ws`).
//!
//! Tunnels raw Docker Unix socket bytes bidirectionally over an authenticated WebSocket
//! connection to a remote Linux/GPU mesh peer (e.g. `linux_01`), so `docker`, `docker buildx`,
//! and Cloudflare Wrangler Containers builds run natively on remote `linux/amd64` hardware
//! with zero QEMU emulation and full support for HTTP/1.1 + BuildKit `Upgrade: h2c/tcp` hijacks.

use std::path::PathBuf;

use anyhow::Result;

/// Default local proxy socket path (`~/.cloudbuild/docker.sock`).
pub fn mesh_docker_socket_path() -> Result<PathBuf> {
    if let Ok(p) = std::env::var("CLOUDBUILD_DOCKER_SOCKET") {
        return Ok(PathBuf::from(p));
    }
    let home = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE"))?;
    Ok(PathBuf::from(home).join(".cloudbuild").join("docker.sock"))
}

/// Detect the real local Docker daemon Unix socket on this machine (never returning our own proxy).
#[cfg(unix)]
pub fn local_docker_socket_path() -> Option<PathBuf> {
    let proxy = mesh_docker_socket_path().ok();
    let candidates = [
        std::env::var("CLOUDBUILD_LOCAL_DOCKER_SOCKET")
            .ok()
            .map(PathBuf::from),
        std::env::var("DOCKER_HOST")
            .ok()
            .and_then(|v| v.strip_prefix("unix://").map(PathBuf::from)),
        Some(PathBuf::from("/var/run/docker.sock")),
        Some(PathBuf::from("/run/docker.sock")),
    ];
    for candidate in candidates.into_iter().flatten() {
        if proxy.as_ref().is_some_and(|p| p == &candidate) {
            continue;
        }
        if candidate.exists() {
            return Some(candidate);
        }
    }
    None
}

#[cfg(not(unix))]
pub fn local_docker_socket_path() -> Option<PathBuf> {
    None
}

#[cfg(unix)]
mod imp {
    use std::path::PathBuf;
    use std::sync::Arc;

    use anyhow::{Context, Result, bail};
    use axum::extract::ws::{Message as AxumWsMessage, WebSocket};
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{UnixListener, UnixStream};
    use tokio::sync::RwLock;
    use tokio_tungstenite::tungstenite::Message as ClientWsMessage;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tracing::{debug, info, warn};

    use super::{local_docker_socket_path, mesh_docker_socket_path};
    use crate::config::HostConfig;
    use crate::local_mesh::{LocalNodesSnapshot, try_local_nodes};

    const CHUNK_SIZE: usize = 64 * 1024;

    /// Server-side bridge (runs on the peer hosting Docker): bridges an authenticated Axum WS
    /// directly to the host's real Docker Unix socket.
    pub async fn bridge_axum_ws_to_docker(mut ws: WebSocket, docker_sock: PathBuf) {
        let unix = match UnixStream::connect(&docker_sock).await {
            Ok(s) => s,
            Err(err) => {
                warn!(socket = %docker_sock.display(), err = %err, "failed to connect to local docker socket");
                let _ = ws.close().await;
                return;
            }
        };

        let (mut u_read, mut u_write) = unix.into_split();
        let (mut ws_tx, mut ws_rx) = ws.split();

        let unix_to_ws = async move {
            let mut buf = vec![0u8; CHUNK_SIZE];
            loop {
                match u_read.read(&mut buf).await {
                    Ok(0) => {
                        let _ = ws_tx.send(AxumWsMessage::Close(None)).await;
                        break;
                    }
                    Ok(n) => {
                        if ws_tx
                            .send(AxumWsMessage::Binary(buf[..n].to_vec().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        };

        let ws_to_unix = async move {
            while let Some(msg) = ws_rx.next().await {
                match msg {
                    Ok(AxumWsMessage::Binary(data)) => {
                        if u_write.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                    Ok(AxumWsMessage::Close(_)) | Err(_) => {
                        let _ = u_write.shutdown().await;
                        break;
                    }
                    Ok(AxumWsMessage::Ping(_))
                    | Ok(AxumWsMessage::Pong(_))
                    | Ok(AxumWsMessage::Text(_)) => {}
                }
            }
        };

        tokio::join!(unix_to_ws, ws_to_unix);
    }

    /// Pick the best remote LAN peer capable of serving Docker builds (preferring `linux/x86_64`
    /// peers like `linux_01` with lowest RTT, avoiding our own local node unless pinned).
    pub fn pick_docker_peer_url(
        snap: &LocalNodesSnapshot,
        self_node_id: Option<&str>,
        pinned_node: Option<&str>,
    ) -> Option<(String, String)> {
        let mut candidates: Vec<(u8, u64, String, String)> = Vec::new();
        for node in &snap.nodes {
            if !node.online {
                continue;
            }
            if let Some(pin) = pinned_node
                && node.node_id.as_str() != pin
            {
                continue;
            }
            if pinned_node.is_none() && self_node_id.is_some_and(|me| me == node.node_id.as_str()) {
                continue;
            }
            let (base_url, latency_ms) =
                if let Some(probe) = snap.direct_peers.get(node.node_id.as_str()) {
                    (probe.base_url.clone(), probe.latency_ms)
                } else if let Some(url) = node
                    .capabilities
                    .relay
                    .as_ref()
                    .map(|r| &r.url)
                    .or_else(|| node.capabilities.storage.as_ref().map(|s| &s.url))
                {
                    (url.clone(), 500)
                } else {
                    continue;
                };
            let has_docker_tag = node
                .capabilities
                .tags
                .iter()
                .any(|t| t.as_str() == "docker");
            if !has_docker_tag && pinned_node.is_none() {
                continue;
            }
            // Tier 0: linux/x86_64 (native Cloudflare Container / server Docker builds)
            // Tier 1: linux/other
            // Tier 2: other OS
            let tier = match (
                node.capabilities.os.as_str(),
                node.capabilities.arch.as_str(),
            ) {
                ("linux", "x86_64") => 0,
                ("linux", _) => 1,
                _ => 2,
            };
            candidates.push((tier, latency_ms, node.node_id.as_str().to_owned(), base_url));
        }
        candidates.sort_by_key(|(tier, rtt, _, _)| (*tier, *rtt));
        candidates
            .into_iter()
            .next()
            .map(|(_, _, id, url)| (id, url))
    }

    fn peer_docker_ws_url(base_url: &str) -> Result<String> {
        let trimmed = base_url.trim_end_matches('/');
        let ws_base = if let Some(rest) = trimmed.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = trimmed.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            bail!("unsupported peer direct_url: {base_url}");
        };
        Ok(format!("{ws_base}/direct/docker/ws"))
    }

    async fn handle_local_docker_client(
        mut client: UnixStream,
        host: HostConfig,
        self_node_id: Option<String>,
        cached_target: Arc<RwLock<Option<(String, String)>>>,
    ) {
        let pinned = std::env::var("CLOUDBUILD_DOCKER_NODE")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let target = if pinned.is_some() {
            if let Some(snap) = try_local_nodes().await {
                pick_docker_peer_url(&snap, self_node_id.as_deref(), pinned.as_deref())
            } else {
                None
            }
        } else {
            let cached = cached_target.read().await.clone();
            if cached.is_some() {
                cached
            } else if let Some(snap) = try_local_nodes().await {
                let picked = pick_docker_peer_url(&snap, self_node_id.as_deref(), None);
                if picked.is_some() {
                    *cached_target.write().await = picked.clone();
                }
                picked
            } else {
                None
            }
        };

        let Some((peer_id, base_url)) = target else {
            // Fallback to local real Docker socket if available and no remote Docker peer is online.
            if let Some(local_sock) = local_docker_socket_path()
                && let Ok(mut local) = UnixStream::connect(&local_sock).await
            {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut local).await;
                return;
            }
            let msg = b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: 62\r\nConnection: close\r\n\r\n{\"message\":\"cloudbuild: no online mesh peer with docker found\"}";
            let _ = client.write_all(msg).await;
            return;
        };

        let ws_url = match peer_docker_ws_url(&base_url) {
            Ok(u) => u,
            Err(err) => {
                warn!(peer = %peer_id, err = %err, "invalid docker peer ws url");
                return;
            }
        };

        let mut req = match ws_url.into_client_request() {
            Ok(r) => r,
            Err(err) => {
                warn!(peer = %peer_id, err = %err, "failed to construct docker ws request");
                return;
            }
        };
        if let Some(tok) = host.resolved_token()
            && let Ok(val) = format!("Bearer {tok}").parse()
        {
            req.headers_mut().insert("authorization", val);
        }

        let ws = match tokio_tungstenite::connect_async(req).await {
            Ok((ws, _)) => ws,
            Err(err) => {
                warn!(peer = %peer_id, err = %err, "failed to connect to remote docker proxy");
                return;
            }
        };
        debug!(peer = %peer_id, "proxying Docker connection over LAN mesh");

        let (mut u_read, mut u_write) = client.into_split();
        let (mut ws_tx, mut ws_rx) = ws.split();

        let unix_to_ws = async move {
            let mut buf = vec![0u8; CHUNK_SIZE];
            loop {
                match u_read.read(&mut buf).await {
                    Ok(0) => {
                        let _ = ws_tx.send(ClientWsMessage::Close(None)).await;
                        break;
                    }
                    Ok(n) => {
                        if ws_tx
                            .send(ClientWsMessage::Binary(buf[..n].to_vec().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        };

        let ws_to_unix = async move {
            while let Some(msg) = ws_rx.next().await {
                match msg {
                    Ok(ClientWsMessage::Binary(data)) => {
                        if u_write.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                    Ok(ClientWsMessage::Close(_)) | Err(_) => {
                        let _ = u_write.shutdown().await;
                        break;
                    }
                    Ok(ClientWsMessage::Ping(_))
                    | Ok(ClientWsMessage::Pong(_))
                    | Ok(ClientWsMessage::Text(_))
                    | Ok(ClientWsMessage::Frame(_)) => {}
                }
            }
        };

        tokio::join!(unix_to_ws, ws_to_unix);
    }

    /// Listen on `~/.cloudbuild/docker.sock` forever and proxy connections to the best LAN Docker peer.
    pub async fn serve_mesh_docker_proxy_forever(
        host: HostConfig,
        self_node_id: Option<String>,
    ) -> Result<()> {
        let sock = mesh_docker_socket_path()?;
        if let Some(parent) = sock.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if sock.exists() {
            let _ = std::fs::remove_file(&sock);
        }
        let listener = UnixListener::bind(&sock)
            .with_context(|| format!("bind mesh docker proxy socket {}", sock.display()))?;
        info!(socket = %sock.display(), "mesh Docker proxy listening");

        // Keep the best LAN Docker peer warm in memory so bursty BuildKit h2c dials
        // never contend on or time out against the loopback control server.
        let cached_target: Arc<RwLock<Option<(String, String)>>> = Arc::new(RwLock::new(None));
        {
            let cache_bg = Arc::clone(&cached_target);
            let me_bg = self_node_id.clone();
            tokio::spawn(async move {
                loop {
                    if let Some(snap) = try_local_nodes().await
                        && let Some(picked) = pick_docker_peer_url(&snap, me_bg.as_deref(), None)
                    {
                        *cache_bg.write().await = Some(picked);
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
            });
        }

        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let h = host.clone();
                    let me = self_node_id.clone();
                    let ct = Arc::clone(&cached_target);
                    tokio::spawn(async move {
                        handle_local_docker_client(stream, h, me, ct).await;
                    });
                }
                Err(err) => {
                    warn!(err = %err, "mesh docker proxy accept error");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use std::collections::{BTreeMap, BTreeSet};

        use cloudbuild_protocol::{
            ArchKind, CapabilityTag, NodeCapabilities, NodeId, NodeSummary, OsKind,
        };

        use super::*;
        use crate::local_mesh::DirectPeerProbe;

        fn mock_node(id: &str, os: OsKind, arch: ArchKind, docker: bool) -> NodeSummary {
            let mut tags = BTreeSet::new();
            if docker {
                tags.insert(CapabilityTag::parse("docker").unwrap());
            }
            let node_id = NodeId::parse(id).unwrap();
            NodeSummary {
                node_id: node_id.clone(),
                online: true,
                capabilities: NodeCapabilities {
                    node_id,
                    hostname: id.to_owned(),
                    os,
                    arch,
                    cpu_cores: 16,
                    total_memory_mb: 65536,
                    gpus: vec![],
                    toolchains: vec![],
                    tags,
                    properties: Default::default(),
                    max_concurrency: 4,
                    protocol_version: 1,
                    committed_cores: None,
                    committed_memory_mb: None,
                    min_free_ram_mb: None,
                    max_load_ratio: None,
                    low_priority: false,
                    storage: None,
                    relay: None,
                },
                telemetry: None,
                connected_at: None,
                last_seen_at: "2026-01-01T00:00:00Z".to_owned(),
                total_jobs: 0,
            }
        }

        #[test]
        fn prefers_linux_x86_64_docker_peer_over_macos() {
            let mut probes = BTreeMap::new();
            probes.insert(
                "mac-01".to_owned(),
                DirectPeerProbe {
                    base_url: "http://10.0.0.11:9876".to_owned(),
                    latency_ms: 5,
                    direct: true,
                    storage: true,
                    relay: true,
                },
            );
            probes.insert(
                "linux_01".to_owned(),
                DirectPeerProbe {
                    base_url: "http://10.0.0.12:9876".to_owned(),
                    latency_ms: 25,
                    direct: true,
                    storage: true,
                    relay: true,
                },
            );
            let snap = LocalNodesSnapshot {
                nodes: vec![
                    mock_node("mac-01", OsKind::Macos, ArchKind::Aarch64, true),
                    mock_node("linux_01", OsKind::Linux, ArchKind::X86_64, true),
                ],
                containers: vec![],
                direct_peers: probes,
                upstream_rtt_ms: Some(40),
                self_node_id: None,
                updated_at_epoch_ms: 0,
            };

            let picked = pick_docker_peer_url(&snap, Some("dev-laptop"), None).unwrap();
            assert_eq!(picked.0, "linux_01");
            assert_eq!(picked.1, "http://10.0.0.12:9876");
        }
    }
}

#[cfg(unix)]
pub use imp::{bridge_axum_ws_to_docker, pick_docker_peer_url, serve_mesh_docker_proxy_forever};
