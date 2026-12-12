//! Local Daemon Hot Peer Table & Direct LAN P2P Fast-Path (`127.0.0.1:8981`).
//!
//! Runs inside the always-on `cloudbuild` daemon so CLI commands (`nodes`, `cache status`,
//! `exec`, `-- <cmd>`, `cargo cloud`) skip cold Cloudflare TLS handshakes and WAN hairpins
//! whenever a matching peer is directly reachable on LAN / Tailscale!

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use cloudbuild_protocol::{NodeSummary, NodesListResponse, RouteConstraints, WorkspaceId};
use futures_util::future::join_all;
use http::{Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{debug, warn};

use crate::client::fetch_mesh_nodes;
use crate::config::{Config, HostConfig};
use crate::relay::{ResolvedCacheTierInfo, build_tiered_cas};

pub const DEFAULT_LOCAL_CONTROL_LISTEN: &str = "127.0.0.1:8981";
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const PEER_PROBE_TIMEOUT_MS: u64 = 450;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectPeerProbe {
    pub base_url: String,
    pub latency_ms: u64,
    pub direct: bool,
    pub storage: bool,
    pub relay: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalNodesSnapshot {
    pub nodes: Vec<NodeSummary>,
    pub direct_peers: BTreeMap<String, DirectPeerProbe>,
    pub upstream_rtt_ms: Option<u64>,
    pub updated_at_epoch_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalCacheSnapshot {
    pub tiers: Vec<ResolvedCacheTierInfo>,
    pub updated_at_epoch_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalRouteRequest {
    pub constraints: RouteConstraints,
    #[serde(default)]
    pub workspace_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectRouteHit {
    pub node_id: String,
    pub ws_url: String,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum LocalRouteResponse {
    Direct {
        node_id: String,
        ws_url: String,
        latency_ms: u64,
    },
    Hub,
}

#[derive(Default)]
struct HotState {
    nodes: Option<LocalNodesSnapshot>,
    cache: Option<LocalCacheSnapshot>,
}

#[derive(Clone)]
struct ControlState {
    self_node_id: Option<String>,
    host: HostConfig,
    hot: Arc<RwLock<HotState>>,
}

#[derive(Debug, Deserialize)]
struct PeerHealthz {
    ok: bool,
    #[serde(default)]
    direct: bool,
    #[serde(default)]
    storage: bool,
    #[serde(default)]
    relay: bool,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

async fn probe_peer_healthz(base_url: &str, timeout_ms: u64) -> Option<DirectPeerProbe> {
    let start = Instant::now();
    let trimmed = base_url.trim_end_matches('/');
    let full = format!("{trimmed}/healthz");
    let uri: Uri = full.parse().ok()?;
    let scheme = uri.scheme_str().unwrap_or("http");
    if scheme != "http" {
        // Direct LAN peers currently serve plain HTTP on :9876 (with Bearer auth).
        return None;
    }
    let host = uri.host()?.to_owned();
    let port = uri.port_u16().unwrap_or(80);
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host}:{port}"));

    let fut = async {
        let tcp = TcpStream::connect((host.as_str(), port)).await.ok()?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .ok()?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method(Method::GET)
            .uri("/healthz")
            .header(http::header::HOST, &authority)
            .body(Full::new(Bytes::new()))
            .ok()?;
        let resp = sender.send_request(req).await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body = resp.into_body().collect().await.ok()?.to_bytes();
        let parsed: PeerHealthz = serde_json::from_slice(&body).ok()?;
        if !parsed.ok {
            return None;
        }
        Some(DirectPeerProbe {
            base_url: trimmed.to_owned(),
            latency_ms: start.elapsed().as_millis() as u64,
            direct: parsed.direct,
            storage: parsed.storage,
            relay: parsed.relay,
        })
    };

    tokio::time::timeout(Duration::from_millis(timeout_ms), fut)
        .await
        .ok()
        .flatten()
}

fn peer_lan_url(node: &NodeSummary) -> Option<String> {
    node.capabilities
        .storage
        .as_ref()
        .map(|s| s.url.clone())
        .or_else(|| node.capabilities.relay.as_ref().map(|r| r.url.clone()))
}

async fn refresh_once(state: &ControlState) {
    let t0 = Instant::now();
    let Ok(resp) = fetch_mesh_nodes(&state.host).await else {
        return;
    };
    let upstream_rtt_ms = t0.elapsed().as_millis() as u64;

    // Probe all online peers with advertised LAN/Tailscale URLs concurrently.
    let mut probe_targets = Vec::new();
    for node in &resp.nodes {
        if !node.online {
            continue;
        }
        if let Some(me) = &state.self_node_id
            && node.node_id.as_str().eq_ignore_ascii_case(me)
        {
            continue;
        }
        if let Some(url) = peer_lan_url(node) {
            probe_targets.push((node.node_id.as_str().to_owned(), url));
        }
    }

    let probed = join_all(probe_targets.into_iter().map(|(id, url)| async move {
        let res = probe_peer_healthz(&url, PEER_PROBE_TIMEOUT_MS).await;
        (id, res)
    }))
    .await;

    let mut direct_peers = BTreeMap::new();
    for (id, res) in probed {
        if let Some(p) = res {
            direct_peers.insert(id, p);
        }
    }

    let cfg = Config::load().unwrap_or_default();
    let cache_tiers = build_tiered_cas(&cfg, &state.host, state.self_node_id.as_deref())
        .await
        .ok()
        .map(|(_, tiers)| tiers);

    let ts = now_epoch_ms();
    let mut guard = state.hot.write().await;
    guard.nodes = Some(LocalNodesSnapshot {
        nodes: resp.nodes,
        direct_peers,
        upstream_rtt_ms: Some(upstream_rtt_ms),
        updated_at_epoch_ms: ts,
    });
    if let Some(tiers) = cache_tiers {
        guard.cache = Some(LocalCacheSnapshot {
            tiers,
            updated_at_epoch_ms: ts,
        });
    }
    debug!(upstream_rtt_ms, "refreshed local daemon hot peer table");
}

/// Start the local loopback control & hot peer table server (`127.0.0.1:8981`).
pub async fn serve_local_control_forever(
    listen: SocketAddr,
    host: HostConfig,
    self_node_id: Option<String>,
) -> Result<()> {
    let listener = TcpListener::bind(listen).await?;
    let state = ControlState {
        self_node_id,
        host,
        hot: Arc::new(RwLock::new(HotState::default())),
    };

    // Background refresher keeps the peer table & LAN reachability probes hot every 5s.
    let bg = state.clone();
    tokio::spawn(async move {
        refresh_once(&bg).await;
        let mut ticker = tokio::time::interval(REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            refresh_once(&bg).await;
        }
    });

    let router = Router::new()
        .route("/local/nodes", get(handle_local_nodes))
        .route("/local/cache", get(handle_local_cache))
        .route("/local/route", post(handle_local_route))
        .with_state(state);

    axum::serve(listener, router).await?;
    Ok(())
}

async fn handle_local_nodes(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    match &guard.nodes {
        Some(snap) => (StatusCode::OK, Json(snap.clone())).into_response(),
        None => (StatusCode::SERVICE_UNAVAILABLE, "warming up").into_response(),
    }
}

async fn handle_local_cache(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    match &guard.cache {
        Some(snap) => (StatusCode::OK, Json(snap.clone())).into_response(),
        None => (StatusCode::SERVICE_UNAVAILABLE, "warming up").into_response(),
    }
}

async fn handle_local_route(
    State(state): State<ControlState>,
    Json(req): Json<LocalRouteRequest>,
) -> impl IntoResponse {
    let guard = state.hot.read().await;
    let Some(snap) = &guard.nodes else {
        return Json(LocalRouteResponse::Hub);
    };
    let decision = select_direct_peer(
        &snap.nodes,
        &snap.direct_peers,
        &req.constraints,
        req.workspace_id.as_deref(),
        state.self_node_id.as_deref(),
    );
    match decision {
        Some(hit) => Json(LocalRouteResponse::Direct {
            node_id: hit.node_id,
            ws_url: hit.ws_url,
            latency_ms: hit.latency_ms,
        }),
        None => Json(LocalRouteResponse::Hub),
    }
}

/// Deterministic capability-safe router matching `workers/cloudbuild-worker/src/mesh-router.ts`,
/// returning a direct LAN WebSocket URL ONLY when the winning online node is LAN-direct reachable.
pub fn select_direct_peer(
    nodes: &[NodeSummary],
    direct_peers: &BTreeMap<String, DirectPeerProbe>,
    constraints: &RouteConstraints,
    workspace_id: Option<&str>,
    self_node_id: Option<&str>,
) -> Option<DirectRouteHit> {
    let mut best: Option<(&NodeSummary, &DirectPeerProbe, i64)> = None;

    for node in nodes {
        if !node.online {
            continue;
        }
        // Never self-route over LAN when we are also registered unless explicitly pinned via `--node`.
        if constraints.node.is_none()
            && let Some(me) = self_node_id
            && node.node_id.as_str().eq_ignore_ascii_case(me)
        {
            continue;
        }
        if let Some(pinned) = &constraints.node
            && !node.node_id.as_str().eq_ignore_ascii_case(pinned.as_str())
        {
            continue;
        }
        if let Some(req_os) = constraints.os
            && node.capabilities.os != req_os
        {
            continue;
        }
        if let Some(req_arch) = constraints.arch
            && node.capabilities.arch != req_arch
        {
            continue;
        }
        if constraints.gpu && node.capabilities.gpus.is_empty() {
            continue;
        }
        if let Some(min_ram) = constraints.min_memory_mb
            && node.capabilities.total_memory_mb < min_ram
        {
            continue;
        }
        // Every required tag must exist in node tags OR toolchains.
        let tags_ok = constraints.require_tags.iter().all(|req| {
            node.capabilities.tags.contains(req)
                || node
                    .capabilities
                    .toolchains
                    .iter()
                    .any(|tc| tc.eq_ignore_ascii_case(req.as_str()))
        });
        if !tags_ok {
            continue;
        }
        let active_jobs = node.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
        let max_c = node.capabilities.max_concurrency.max(1);
        if active_jobs >= max_c {
            continue;
        }

        // Only eligible for direct LAN fast path if we have a verified `direct: true` probe.
        let Some(probe) = direct_peers.get(node.node_id.as_str()) else {
            continue;
        };
        if !probe.direct {
            continue;
        }

        // Score: warm workspace affinity > free slots > free RAM > CPU cores > lower LAN latency.
        let mut score: i64 = 0;
        if let Some(ws) = workspace_id
            && let Some(t) = &node.telemetry
            && t.warm_workspaces.iter().any(|w| w.as_str() == ws)
        {
            score += 50_000;
        }
        let free_slots = (max_c.saturating_sub(active_jobs)) as i64;
        score += free_slots * 1_000;
        let free_ram_gb = node
            .telemetry
            .as_ref()
            .map(|t| (t.free_memory_mb / 1024) as i64)
            .unwrap_or(0);
        score += free_ram_gb * 10;
        score += (node.capabilities.cpu_cores as i64) * 5;
        score -= (probe.latency_ms as i64).min(500);

        if best.map(|(_, _, s)| score > s).unwrap_or(true) {
            best = Some((node, probe, score));
        }
    }

    let (node, probe, _) = best?;
    let ws_base = probe
        .base_url
        .strip_prefix("http://")
        .map(|rest| format!("ws://{rest}"))
        .or_else(|| {
            probe
                .base_url
                .strip_prefix("https://")
                .map(|rest| format!("wss://{rest}"))
        })?;
    Some(DirectRouteHit {
        node_id: node.node_id.as_str().to_owned(),
        ws_url: format!("{ws_base}/direct/ws"),
        latency_ms: probe.latency_ms,
    })
}

// ---------------------------------------------------------------------------
// Fast loopback client helpers (called by CLI & RpcClient; <2ms when daemon is running)
// ---------------------------------------------------------------------------

async fn local_http(method: Method, path: &str, body: Bytes) -> Option<Bytes> {
    let addr = std::env::var("CLOUDBUILD_LOCAL_CONTROL")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_LOCAL_CONTROL_LISTEN.to_owned());
    let fut = async {
        let tcp = TcpStream::connect(&addr).await.ok()?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .ok()?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(http::header::HOST, &addr);
        if !body.is_empty() {
            builder = builder.header(http::header::CONTENT_TYPE, "application/json");
        }
        let req = builder.body(Full::new(body)).ok()?;
        let resp = sender.send_request(req).await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        Some(resp.into_body().collect().await.ok()?.to_bytes())
    };
    tokio::time::timeout(Duration::from_millis(120), fut)
        .await
        .ok()
        .flatten()
}

pub async fn try_local_nodes() -> Option<LocalNodesSnapshot> {
    let bytes = local_http(Method::GET, "/local/nodes", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_cache() -> Option<LocalCacheSnapshot> {
    let bytes = local_http(Method::GET, "/local/cache", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_direct_route(
    constraints: &RouteConstraints,
    workspace_id: Option<&WorkspaceId>,
) -> Option<DirectRouteHit> {
    if std::env::var("CLOUDBUILD_NO_DIRECT")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        return None;
    }
    let payload = serde_json::to_vec(&LocalRouteRequest {
        constraints: constraints.clone(),
        workspace_id: workspace_id.map(|w| w.as_str().to_owned()),
    })
    .ok()?;
    let bytes = local_http(Method::POST, "/local/route", Bytes::from(payload)).await?;
    match serde_json::from_slice::<LocalRouteResponse>(&bytes).ok()? {
        LocalRouteResponse::Direct {
            node_id,
            ws_url,
            latency_ms,
        } => Some(DirectRouteHit {
            node_id,
            ws_url,
            latency_ms,
        }),
        LocalRouteResponse::Hub => None,
    }
}

/// Convert a [`LocalNodesSnapshot`] into the standard [`NodesListResponse`].
pub fn snapshot_to_nodes_response(snap: LocalNodesSnapshot) -> NodesListResponse {
    NodesListResponse { nodes: snap.nodes }
}

/// Suppress unused warning if caller only uses subset.
#[allow(dead_code)]
fn _keep_warn_import() {
    warn!("unused");
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use cloudbuild_protocol::{
        ArchKind, CapabilityTag, GpuInfo, NodeCapabilities, NodeId, NodeTelemetry, OsKind,
        PROTOCOL_VERSION,
    };

    use super::*;

    fn mk_node(id: &str, os: OsKind, gpu: bool, tags: &[&str]) -> NodeSummary {
        NodeSummary {
            node_id: NodeId::parse(id).unwrap(),
            online: true,
            capabilities: NodeCapabilities {
                node_id: NodeId::parse(id).unwrap(),
                hostname: id.to_owned(),
                os,
                arch: if os == OsKind::Macos {
                    ArchKind::Aarch64
                } else {
                    ArchKind::X86_64
                },
                cpu_cores: 16,
                total_memory_mb: 65536,
                gpus: if gpu {
                    vec![GpuInfo {
                        vendor: "nvidia".to_owned(),
                        model: "GPU".to_owned(),
                        vram_mb: Some(11264),
                    }]
                } else {
                    vec![]
                },
                toolchains: vec!["cargo".to_owned()],
                tags: tags
                    .iter()
                    .map(|t| CapabilityTag::parse(*t).unwrap())
                    .collect::<BTreeSet<_>>(),
                max_concurrency: 4,
                protocol_version: PROTOCOL_VERSION,
                storage: None,
                relay: None,
            },
            telemetry: Some(NodeTelemetry {
                load_avg_1m: 1.0,
                free_memory_mb: 32768,
                disk_free_gb: 200,
                active_jobs: 0,
                warm_workspaces: vec![],
                uptime_secs: 100,
            }),
            connected_at: None,
            last_seen_at: String::new(),
            total_jobs: 0,
        }
    }

    #[test]
    fn direct_router_respects_os_gpu_tags_and_direct_flag() {
        let nodes = vec![
            mk_node(
                "mac-01",
                OsKind::Macos,
                false,
                &["ios-signing", "xcode"],
            ),
            mk_node("linux_01", OsKind::Linux, true, &["cuda", "docker"]),
        ];
        let mut probes = BTreeMap::new();
        probes.insert(
            "linux_01".to_owned(),
            DirectPeerProbe {
                base_url: "http://10.0.0.12:9876".to_owned(),
                latency_ms: 8,
                direct: true,
                storage: true,
                relay: true,
            },
        );

        // Linux GPU matches linux_01 direct LAN fast path!
        let c_linux = RouteConstraints {
            os: Some(OsKind::Linux),
            gpu: true,
            ..Default::default()
        };
        let hit = select_direct_peer(&nodes, &probes, &c_linux, None, Some("dev-laptop")).unwrap();
        assert_eq!(hit.node_id, "linux_01");
        assert_eq!(hit.ws_url, "ws://10.0.0.12:9876/direct/ws");

        // macOS ios-signing has NO direct probe -> returns None (falls back to Hub cleanly!).
        let c_ios = RouteConstraints {
            os: Some(OsKind::Macos),
            require_tags: vec![CapabilityTag::parse("ios-signing").unwrap()],
            ..Default::default()
        };
        assert!(select_direct_peer(&nodes, &probes, &c_ios, None, Some("dev-laptop")).is_none());
    }
}
