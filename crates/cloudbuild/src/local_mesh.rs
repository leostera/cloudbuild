//! Local Daemon Hot Peer Table & Direct LAN P2P Fast-Path (`127.0.0.1:8981`).
//!
//! Runs inside the always-on `cloudbuild` daemon so CLI commands (`nodes`, `cache status`,
//! `exec`, `-- <cmd>`, `cargo cloud`) skip cold Cloudflare TLS handshakes and WAN hairpins
//! whenever a matching peer is directly reachable on LAN / Tailscale!

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use cloudbuild_protocol::{
    CloudContainerSummary, NodeSummary, NodesListResponse, RouteConstraints, WorkspaceId,
};
use futures_util::future::join_all;
use futures_util::stream::StreamExt;
use http::{HeaderName, HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, broadcast};
use tokio_stream::wrappers::BroadcastStream;
use tracing::{debug, warn};

use crate::client::fetch_mesh_nodes;
use crate::config::{Config, HostConfig};
use crate::relay::{ResolvedCacheTierInfo, build_tiered_cas};

pub const DEFAULT_LOCAL_CONTROL_LISTEN: &str = "127.0.0.1:8981";
const REFRESH_INTERVAL: Duration = Duration::from_millis(750);
const PEER_PROBE_TIMEOUT_MS: u64 = 450;
const MAX_EVENT_HISTORY: usize = 250;
const MAX_TRANSFER_HISTORY: usize = 120;
const DAEMON_METRICS_WINDOW: usize = 120;
/// Short reservation window covering the gap between direct LAN dispatch and the next hub
/// telemetry poll so concurrent bursts (`bazel --jobs=32`) spread immediately across peers.
const PENDING_DISPATCH_TTL: Duration = Duration::from_secs(2);
/// Soft overload threshold (`effective_load / cpu_cores`) matching `mesh-router.ts`.
const OVERLOAD_LOAD_RATIO: f64 = 1.25;
/// Aggregate cluster load ratio above which cloud-compatible jobs defer to Cloudflare Containers.
const CLUSTER_CLOUD_OVERFLOW_RATIO: f64 = 0.85;

const CONTAINER_BUILTIN_TAGS: &[&str] = &[
    "linux",
    "x86_64",
    "cargo",
    "rustc",
    "rust",
    "bun",
    "node",
    "vite",
    "container",
];

fn can_use_container_fallback(constraints: &RouteConstraints) -> bool {
    if constraints.fallback == cloudbuild_protocol::FallbackPolicy::None {
        return false;
    }
    if constraints.node.is_some() || constraints.gpu || !constraints.probes.is_empty() {
        return false;
    }
    if let Some(os) = constraints.os
        && os != cloudbuild_protocol::OsKind::Linux
    {
        return false;
    }
    if let Some(arch) = constraints.arch
        && arch != cloudbuild_protocol::ArchKind::X86_64
    {
        return false;
    }
    for tag in &constraints.require_tags {
        if !CONTAINER_BUILTIN_TAGS
            .iter()
            .any(|b| b.eq_ignore_ascii_case(tag.as_str()))
        {
            return false;
        }
    }
    for cap in constraints.min_versions.keys() {
        if !CONTAINER_BUILTIN_TAGS
            .iter()
            .any(|b| b.eq_ignore_ascii_case(cap.as_str()))
        {
            return false;
        }
    }
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferRecord {
    pub id: String,
    pub ts_epoch_ms: u64,
    /// Source peer/tier (e.g. `"local"`, `"mac-01"`, `"linux_01"`, `"rbe-cache"`).
    pub from: String,
    /// Destination peer/tier (e.g. `"linux_01"`, `"local"`, `"cf-container"`, `"rbe-cache"`).
    pub to: String,
    /// Transfer category: `"sync"`, `"artifact"`, `"cache"`, `"cas"`.
    pub kind: String,
    /// Short human label (e.g. `"main (14 files)"`, `"rustc cloudbuild"`).
    pub label: String,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub duration_ms: u64,
    /// `"active"`, `"done"`, or `"err"`.
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshEvent {
    pub ts_epoch_ms: u64,
    /// Category: `"node"`, `"route"`, `"cache"`, `"rbe"`, `"job"`, `"system"`.
    pub kind: String,
    /// Severity: `"ok"`, `"info"`, `"warn"`, `"err"`.
    pub level: String,
    /// Originating node or subsystem (e.g. `"linux_01"`, `"rustc"`, `"rbe"`, `"lan"`).
    pub source: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSummary {
    pub id: String,
    pub status: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub routed_to: Option<String>,
    #[serde(default)]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub created_at: Option<String>,
}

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
    #[serde(default)]
    pub containers: Vec<CloudContainerSummary>,
    pub direct_peers: BTreeMap<String, DirectPeerProbe>,
    pub upstream_rtt_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub self_node_id: Option<String>,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LocalMetricsSnapshot {
    pub node_load: BTreeMap<String, Vec<f64>>,
    pub node_ram_pct: BTreeMap<String, Vec<f64>>,
    pub peer_rtt_ms: BTreeMap<String, Vec<f64>>,
    pub hub_rtt_ms: Vec<f64>,
    pub up_kib: Vec<f64>,
    pub down_kib: Vec<f64>,
    pub cache_kib: Vec<f64>,
    pub active_jobs: Vec<f64>,
    pub throughput_spark: Vec<u64>,
    pub cache_hits: u64,
    pub cache_stores: u64,
    pub lan_routes: u64,
    pub total_transferred_bytes: u64,
}

#[derive(Default)]
struct DaemonMetrics {
    node_load: BTreeMap<String, VecDeque<f64>>,
    node_ram_pct: BTreeMap<String, VecDeque<f64>>,
    peer_rtt_ms: BTreeMap<String, VecDeque<f64>>,
    hub_rtt_ms: VecDeque<f64>,
    up_kib: VecDeque<f64>,
    down_kib: VecDeque<f64>,
    cache_kib: VecDeque<f64>,
    active_jobs: VecDeque<f64>,
    throughput_spark: VecDeque<u64>,
    up_bytes_bucket: u64,
    down_bytes_bucket: u64,
    cache_bytes_bucket: u64,
    cache_hits: u64,
    cache_stores: u64,
    lan_routes: u64,
    total_transferred_bytes: u64,
}

impl DaemonMetrics {
    fn push_f64(q: &mut VecDeque<f64>, v: f64) {
        if q.len() >= DAEMON_METRICS_WINDOW {
            q.pop_front();
        }
        q.push_back(v);
    }

    fn push_u64(q: &mut VecDeque<u64>, v: u64) {
        if q.len() >= DAEMON_METRICS_WINDOW {
            q.pop_front();
        }
        q.push_back(v);
    }

    fn record_event(&mut self, ev: &MeshEvent) {
        if ev.kind == "cache" {
            if ev.message.starts_with("HIT ") {
                self.cache_hits = self.cache_hits.saturating_add(1);
            } else if ev.message.starts_with("STORE ") {
                self.cache_stores = self.cache_stores.saturating_add(1);
            }
        } else if ev.kind == "route" && ev.message.contains("direct LAN") {
            self.lan_routes = self.lan_routes.saturating_add(1);
        }
    }

    fn record_transfer_delta(&mut self, tr: &TransferRecord, delta: u64) {
        if delta == 0 {
            return;
        }
        self.total_transferred_bytes = self.total_transferred_bytes.saturating_add(delta);
        if tr.kind == "cache" {
            self.cache_bytes_bucket = self.cache_bytes_bucket.saturating_add(delta);
        } else if tr.from == "local" {
            self.up_bytes_bucket = self.up_bytes_bucket.saturating_add(delta);
        } else {
            self.down_bytes_bucket = self.down_bytes_bucket.saturating_add(delta);
        }
    }

    fn sample_from_snapshot(&mut self, snap: Option<&LocalNodesSnapshot>) {
        let mut total_jobs: u32 = 0;
        if let Some(s) = snap {
            for n in &s.nodes {
                if !n.online {
                    continue;
                }
                let id = n.node_id.as_str().to_owned();
                if let Some(t) = &n.telemetry {
                    total_jobs = total_jobs.saturating_add(t.active_jobs);
                    Self::push_f64(
                        self.node_load.entry(id.clone()).or_default(),
                        t.load_avg_1m as f64,
                    );
                    if n.capabilities.total_memory_mb > 0 {
                        let used = n
                            .capabilities
                            .total_memory_mb
                            .saturating_sub(t.free_memory_mb);
                        let pct = (used as f64 / n.capabilities.total_memory_mb as f64) * 100.0;
                        Self::push_f64(
                            self.node_ram_pct.entry(id).or_default(),
                            pct.clamp(0.0, 100.0),
                        );
                    }
                }
            }
            for c in &s.containers {
                total_jobs = total_jobs.saturating_add(c.active_sessions);
            }
            for (id, probe) in &s.direct_peers {
                if probe.direct {
                    Self::push_f64(
                        self.peer_rtt_ms.entry(id.clone()).or_default(),
                        probe.latency_ms as f64,
                    );
                }
            }
            if let Some(ms) = s.upstream_rtt_ms {
                Self::push_f64(&mut self.hub_rtt_ms, ms as f64);
            }
        }

        let up_kib = self.up_bytes_bucket as f64 / 1024.0;
        let down_kib = self.down_bytes_bucket as f64 / 1024.0;
        let cache_kib = self.cache_bytes_bucket as f64 / 1024.0;
        let total_kib =
            (self.up_bytes_bucket + self.down_bytes_bucket + self.cache_bytes_bucket) / 1024;
        self.up_bytes_bucket = 0;
        self.down_bytes_bucket = 0;
        self.cache_bytes_bucket = 0;

        Self::push_f64(&mut self.up_kib, up_kib);
        Self::push_f64(&mut self.down_kib, down_kib);
        Self::push_f64(&mut self.cache_kib, cache_kib);
        Self::push_f64(&mut self.active_jobs, total_jobs as f64);
        Self::push_u64(&mut self.throughput_spark, total_kib);
    }

    fn snapshot(&self) -> LocalMetricsSnapshot {
        LocalMetricsSnapshot {
            node_load: self
                .node_load
                .iter()
                .map(|(k, v)| (k.clone(), v.iter().copied().collect()))
                .collect(),
            node_ram_pct: self
                .node_ram_pct
                .iter()
                .map(|(k, v)| (k.clone(), v.iter().copied().collect()))
                .collect(),
            peer_rtt_ms: self
                .peer_rtt_ms
                .iter()
                .map(|(k, v)| (k.clone(), v.iter().copied().collect()))
                .collect(),
            hub_rtt_ms: self.hub_rtt_ms.iter().copied().collect(),
            up_kib: self.up_kib.iter().copied().collect(),
            down_kib: self.down_kib.iter().copied().collect(),
            cache_kib: self.cache_kib.iter().copied().collect(),
            active_jobs: self.active_jobs.iter().copied().collect(),
            throughput_spark: self.throughput_spark.iter().copied().collect(),
            cache_hits: self.cache_hits,
            cache_stores: self.cache_stores,
            lan_routes: self.lan_routes,
            total_transferred_bytes: self.total_transferred_bytes,
        }
    }
}

#[derive(Default)]
struct HotState {
    nodes: Option<LocalNodesSnapshot>,
    cache: Option<LocalCacheSnapshot>,
    jobs: Vec<JobSummary>,
    events: VecDeque<MeshEvent>,
    transfers: VecDeque<TransferRecord>,
    metrics: DaemonMetrics,
    /// Short-lived local dispatch timestamps per node to spread bursts before the next heartbeat.
    pending_dispatches: HashMap<String, Vec<Instant>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "stream", rename_all = "lowercase")]
pub enum LiveStreamItem {
    Event(MeshEvent),
    Transfer(TransferRecord),
}

#[derive(Clone)]
struct ControlState {
    self_node_id: Option<String>,
    host: HostConfig,
    hot: Arc<RwLock<HotState>>,
    events_tx: broadcast::Sender<LiveStreamItem>,
}

impl ControlState {
    async fn push_event(&self, ev: MeshEvent) {
        {
            let mut guard = self.hot.write().await;
            guard.metrics.record_event(&ev);
            if guard.events.len() >= MAX_EVENT_HISTORY {
                guard.events.pop_front();
            }
            guard.events.push_back(ev.clone());
        }
        let _ = self.events_tx.send(LiveStreamItem::Event(ev));
    }

    async fn upsert_transfer(&self, tr: TransferRecord) {
        {
            let mut guard = self.hot.write().await;
            if let Some(pos) = guard.transfers.iter().position(|t| t.id == tr.id) {
                let prev = guard.transfers[pos].bytes;
                let delta = tr.bytes.saturating_sub(prev);
                guard.metrics.record_transfer_delta(&tr, delta);
                guard.transfers[pos] = tr.clone();
            } else {
                guard.metrics.record_transfer_delta(&tr, tr.bytes);
                if guard.transfers.len() >= MAX_TRANSFER_HISTORY {
                    guard.transfers.pop_front();
                }
                guard.transfers.push_back(tr.clone());
            }
        }
        let _ = self.events_tx.send(LiveStreamItem::Transfer(tr));
    }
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

async fn refresh_once(state: &ControlState, include_cache_tiers: bool) {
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

    let cache_tiers = if include_cache_tiers {
        let cfg = Config::load().unwrap_or_default();
        build_tiered_cas(&cfg, &state.host, state.self_node_id.as_deref())
            .await
            .ok()
            .map(|(_, tiers)| tiers)
    } else {
        None
    };

    let recent_jobs = fetch_recent_jobs(&state.host, 15).await.unwrap_or_default();

    // Emit live delta events (node online/offline, job counts, direct LAN transitions).
    let ts = now_epoch_ms();
    let mut delta_events: Vec<MeshEvent> = Vec::new();
    {
        let guard = state.hot.read().await;
        if let Some(prev) = &guard.nodes {
            let prev_by_id: BTreeMap<&str, &NodeSummary> =
                prev.nodes.iter().map(|n| (n.node_id.as_str(), n)).collect();
            for node in &resp.nodes {
                let id = node.node_id.as_str();
                let prev_node = prev_by_id.get(id).copied();
                let was_online = prev_node.map(|p| p.online).unwrap_or(false);
                if node.online && !was_online {
                    delta_events.push(MeshEvent {
                        ts_epoch_ms: ts,
                        kind: "node".to_owned(),
                        level: "ok".to_owned(),
                        source: id.to_owned(),
                        message: format!(
                            "joined mesh ({}/{}, {}c)",
                            node.capabilities.os,
                            node.capabilities.arch,
                            node.capabilities.cpu_cores
                        ),
                    });
                } else if !node.online && was_online {
                    delta_events.push(MeshEvent {
                        ts_epoch_ms: ts,
                        kind: "node".to_owned(),
                        level: "warn".to_owned(),
                        source: id.to_owned(),
                        message: "went offline".to_owned(),
                    });
                }
                if let Some(p) = prev_node {
                    let prev_active = p.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
                    let curr_active = node.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
                    if curr_active > prev_active {
                        delta_events.push(MeshEvent {
                            ts_epoch_ms: ts,
                            kind: "job".to_owned(),
                            level: "info".to_owned(),
                            source: id.to_owned(),
                            message: format!(
                                "started job ({curr_active}/{} active)",
                                node.capabilities.max_concurrency
                            ),
                        });
                    } else if node.total_jobs > p.total_jobs {
                        delta_events.push(MeshEvent {
                            ts_epoch_ms: ts,
                            kind: "job".to_owned(),
                            level: "ok".to_owned(),
                            source: id.to_owned(),
                            message: format!("completed job (total {})", node.total_jobs),
                        });
                    }
                }
                let had_lan = prev.direct_peers.get(id).map(|p| p.direct).unwrap_or(false);
                let has_lan = direct_peers.get(id).map(|p| p.direct).unwrap_or(false);
                if has_lan && !had_lan {
                    let ms = direct_peers.get(id).map(|p| p.latency_ms).unwrap_or(0);
                    delta_events.push(MeshEvent {
                        ts_epoch_ms: ts,
                        kind: "route".to_owned(),
                        level: "ok".to_owned(),
                        source: id.to_owned(),
                        message: format!("direct LAN peer ready ({ms}ms)"),
                    });
                }
            }
        }
    }

    {
        let mut guard = state.hot.write().await;
        guard.nodes = Some(LocalNodesSnapshot {
            nodes: resp.nodes,
            containers: resp.containers,
            direct_peers,
            upstream_rtt_ms: Some(upstream_rtt_ms),
            self_node_id: state.self_node_id.clone(),
            updated_at_epoch_ms: ts,
        });
        if let Some(tiers) = cache_tiers {
            guard.cache = Some(LocalCacheSnapshot {
                tiers,
                updated_at_epoch_ms: ts,
            });
        }
        guard.jobs = recent_jobs;
    }
    for ev in delta_events {
        state.push_event(ev).await;
    }
    debug!(upstream_rtt_ms, "refreshed local daemon hot peer table");
}

/// Fetch recent jobs from `GET /jobs?limit=N` on the hub.
pub async fn fetch_recent_jobs(host: &HostConfig, limit: usize) -> Option<Vec<JobSummary>> {
    let base = host.http_base_url().ok()?;
    let full = format!("{base}/jobs?limit={limit}");
    let uri: Uri = full.parse().ok()?;
    let scheme = uri.scheme_str().unwrap_or("http");
    let host_name = uri.host()?.to_owned();
    let port = uri
        .port_u16()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    let authority = uri
        .authority()
        .map(|a| a.as_str().to_owned())
        .unwrap_or_else(|| format!("{host_name}:{port}"));
    let pq = uri
        .path_and_query()
        .map(|x| x.as_str().to_owned())
        .unwrap_or_else(|| "/jobs".to_owned());

    let mut req_builder = Request::builder()
        .method(Method::GET)
        .uri(&pq)
        .header(http::header::HOST, &authority);
    if let Some(tok) = host.resolved_token() {
        req_builder = req_builder.header(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok}")).ok()?,
        );
    }
    if let Some(id) = &host.cf_access_client_id {
        req_builder = req_builder.header(
            HeaderName::from_static("cf-access-client-id"),
            HeaderValue::from_str(id).ok()?,
        );
    }
    if let Some(sec) = &host.cf_access_client_secret {
        req_builder = req_builder.header(
            HeaderName::from_static("cf-access-client-secret"),
            HeaderValue::from_str(sec).ok()?,
        );
    }
    let req = req_builder.body(Full::new(Bytes::new())).ok()?;

    let fut = async {
        let tcp = TcpStream::connect((host_name.as_str(), port)).await.ok()?;
        let resp = if scheme == "https" {
            let connector = native_tls::TlsConnector::new().ok()?;
            let connector = tokio_native_tls::TlsConnector::from(connector);
            let tls = connector.connect(&host_name, tcp).await.ok()?;
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
                .await
                .ok()?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.ok()?
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .ok()?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.send_request(req).await.ok()?
        };
        if !resp.status().is_success() {
            return None;
        }
        let body = resp.into_body().collect().await.ok()?.to_bytes();
        #[derive(Deserialize)]
        struct JobsWrap {
            #[serde(default)]
            jobs: Vec<JobSummary>,
        }
        if let Ok(w) = serde_json::from_slice::<JobsWrap>(&body) {
            return Some(w.jobs);
        }
        serde_json::from_slice::<Vec<JobSummary>>(&body).ok()
    };

    tokio::time::timeout(Duration::from_secs(3), fut)
        .await
        .ok()
        .flatten()
}

/// Start the local loopback control & hot peer table server (`127.0.0.1:8981`).
pub async fn serve_local_control_forever(
    listen: SocketAddr,
    host: HostConfig,
    self_node_id: Option<String>,
) -> Result<()> {
    let listener = TcpListener::bind(listen).await?;
    let (events_tx, _) = broadcast::channel(256);
    let state = ControlState {
        self_node_id,
        host,
        hot: Arc::new(RwLock::new(HotState::default())),
        events_tx,
    };

    state
        .push_event(MeshEvent {
            ts_epoch_ms: now_epoch_ms(),
            kind: "system".to_owned(),
            level: "ok".to_owned(),
            source: "daemon".to_owned(),
            message: format!("local mesh control online on {listen}"),
        })
        .await;

    // Background refresher keeps the peer table & LAN reachability probes hot every 750ms
    // (cache tier probe runs on tick 0 and every 4th tick ~= 3s).
    let bg = state.clone();
    tokio::spawn(async move {
        refresh_once(&bg, true).await;
        // Immediately seed the first metrics sample as soon as the initial snapshot lands.
        {
            let mut guard = bg.hot.write().await;
            let snap = guard.nodes.clone();
            guard.metrics.sample_from_snapshot(snap.as_ref());
        }
        let mut ticker = tokio::time::interval(REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tick: u64 = 0;
        loop {
            ticker.tick().await;
            tick = tick.wrapping_add(1);
            refresh_once(&bg, tick.is_multiple_of(4)).await;
        }
    });

    // Dedicated 1Hz time-series metrics sampler so `cloudbuild dash` opens immediately
    // with preloaded Grafana curves instead of starting empty at 0.
    let metrics_bg = state.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let mut guard = metrics_bg.hot.write().await;
            if guard.nodes.is_some() {
                let snap = guard.nodes.clone();
                guard.metrics.sample_from_snapshot(snap.as_ref());
            }
        }
    });

    let router = Router::new()
        .route("/local/nodes", get(handle_local_nodes))
        .route("/local/cache", get(handle_local_cache))
        .route("/local/jobs", get(handle_local_jobs))
        .route("/local/metrics", get(handle_local_metrics))
        .route(
            "/local/transfers",
            get(handle_local_transfers_get).post(handle_local_transfers_post),
        )
        .route(
            "/local/events",
            get(handle_local_events_get).post(handle_local_events_post),
        )
        .route("/local/events/stream", get(handle_local_events_sse))
        .route("/local/route", post(handle_local_route))
        .with_state(state);

    axum::serve(listener, router).await?;
    Ok(())
}

async fn handle_local_transfers_get(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    let items: Vec<TransferRecord> = guard.transfers.iter().cloned().collect();
    Json(items)
}

async fn handle_local_transfers_post(
    State(state): State<ControlState>,
    Json(mut tr): Json<TransferRecord>,
) -> impl IntoResponse {
    if tr.ts_epoch_ms == 0 {
        tr.ts_epoch_ms = now_epoch_ms();
    }
    state.upsert_transfer(tr).await;
    StatusCode::ACCEPTED
}

async fn handle_local_jobs(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    Json(guard.jobs.clone())
}

async fn handle_local_metrics(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    Json(guard.metrics.snapshot())
}

async fn handle_local_events_get(State(state): State<ControlState>) -> impl IntoResponse {
    let guard = state.hot.read().await;
    let items: Vec<MeshEvent> = guard.events.iter().cloned().collect();
    Json(items)
}

async fn handle_local_events_post(
    State(state): State<ControlState>,
    Json(mut ev): Json<MeshEvent>,
) -> impl IntoResponse {
    if ev.ts_epoch_ms == 0 {
        ev.ts_epoch_ms = now_epoch_ms();
    }
    state.push_event(ev).await;
    StatusCode::ACCEPTED
}

async fn handle_local_events_sse(
    State(state): State<ControlState>,
) -> Sse<impl futures_util::Stream<Item = std::result::Result<SseEvent, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| async move {
        match item {
            Ok(ev) => {
                let data = serde_json::to_string(&ev).ok()?;
                Some(Ok(SseEvent::default().data(data)))
            }
            Err(_) => None,
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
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
    let mut guard = state.hot.write().await;
    let now = Instant::now();
    // Prune expired burst reservations and build the current in-flight counts per node.
    let mut inflight: HashMap<String, u32> = HashMap::new();
    guard.pending_dispatches.retain(|node_id, times| {
        times.retain(|t| now.saturating_duration_since(*t) < PENDING_DISPATCH_TTL);
        if !times.is_empty() {
            inflight.insert(node_id.clone(), times.len() as u32);
            true
        } else {
            false
        }
    });

    let Some(snap) = &guard.nodes else {
        return Json(LocalRouteResponse::Hub);
    };
    let decision = select_direct_peer_with_inflight(
        &snap.nodes,
        &snap.direct_peers,
        &req.constraints,
        req.workspace_id.as_deref(),
        state.self_node_id.as_deref(),
        &inflight,
    );
    match decision {
        Some(hit) => {
            guard
                .pending_dispatches
                .entry(hit.node_id.clone())
                .or_default()
                .push(now);
            Json(LocalRouteResponse::Direct {
                node_id: hit.node_id,
                ws_url: hit.ws_url,
                latency_ms: hit.latency_ms,
            })
        }
        None => Json(LocalRouteResponse::Hub),
    }
}

/// Deterministic capability-safe, load-aware router matching
/// `workers/cloudbuild-worker/src/mesh-router.ts`, returning a direct LAN WebSocket URL ONLY when
/// the winning online node is LAN-direct reachable.
pub fn select_direct_peer(
    nodes: &[NodeSummary],
    direct_peers: &BTreeMap<String, DirectPeerProbe>,
    constraints: &RouteConstraints,
    workspace_id: Option<&str>,
    self_node_id: Option<&str>,
) -> Option<DirectRouteHit> {
    select_direct_peer_with_inflight(
        nodes,
        direct_peers,
        constraints,
        workspace_id,
        self_node_id,
        &HashMap::new(),
    )
}

pub fn select_direct_peer_with_inflight(
    nodes: &[NodeSummary],
    direct_peers: &BTreeMap<String, DirectPeerProbe>,
    constraints: &RouteConstraints,
    workspace_id: Option<&str>,
    self_node_id: Option<&str>,
    local_inflight: &HashMap<String, u32>,
) -> Option<DirectRouteHit> {
    // Dynamic capability probes require Hub-coordinated lazy probe fan-out + TTL cache.
    // Never bypass probes via the direct LAN fast path.
    if !constraints.probes.is_empty() {
        return None;
    }

    let mut direct_healthy: Vec<(&NodeSummary, &DirectPeerProbe, i64)> = Vec::new();
    let mut direct_overloaded: Vec<(&NodeSummary, &DirectPeerProbe, i64)> = Vec::new();
    let mut has_healthy_non_direct = false;
    let mut eligible_load_sum: f64 = 0.0;
    let mut eligible_cores_sum: f64 = 0.0;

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
        if let Some(floor_mb) = node.capabilities.min_free_ram_mb.filter(|&m| m > 0)
            && let Some(tel) = &node.telemetry
            && tel.free_memory_mb > 0
            && tel.free_memory_mb < floor_mb
        {
            continue;
        }
        if let Some(min_ram) = constraints.min_memory_mb {
            let committed_ram = node
                .capabilities
                .committed_memory_mb
                .filter(|&m| m > 0)
                .map(|m| m.min(node.capabilities.total_memory_mb))
                .unwrap_or(node.capabilities.total_memory_mb);
            if committed_ram < min_ram {
                continue;
            }
            if let Some(tel) = &node.telemetry
                && tel.free_memory_mb > 0
                && tel.free_memory_mb < min_ram
            {
                continue;
            }
        }
        // Every required tag must exist in node tags OR toolchains (case-insensitive, matching `mesh-router.ts`).
        let tags_ok = constraints.require_tags.iter().all(|req| {
            node.capabilities
                .tags
                .iter()
                .any(|t| t.as_str().eq_ignore_ascii_case(req.as_str()))
                || node
                    .capabilities
                    .toolchains
                    .iter()
                    .any(|tc| tc.eq_ignore_ascii_case(req.as_str()))
        });
        if !tags_ok {
            continue;
        }
        // Check minimum version constraints against cached node properties.
        let versions_ok = constraints.min_versions.iter().all(|(cap, min_ver)| {
            node.capabilities
                .properties
                .get(cap)
                .is_some_and(|actual| cloudbuild_protocol::version_satisfies_min(actual, min_ver))
        });
        if !versions_ok {
            continue;
        }

        let pending = local_inflight
            .get(node.node_id.as_str())
            .copied()
            .unwrap_or(0);
        let reported_jobs = node.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
        let effective_jobs = reported_jobs.saturating_add(pending);
        let max_c = node.capabilities.max_concurrency.max(1);
        if effective_jobs >= max_c {
            continue;
        }

        let cores = node.capabilities.cpu_cores.max(1) as f64;
        let reported_load = node
            .telemetry
            .as_ref()
            .map(|t| t.load_avg_1m.max(0.0) as f64)
            .unwrap_or(0.0);
        let effective_load = reported_load + (pending as f64);
        let load_ratio = effective_load / cores;
        let node_overload_ceiling = node
            .capabilities
            .max_load_ratio
            .filter(|r| r.is_finite() && *r > 0.0)
            .map(|r| (r as f64).min(OVERLOAD_LOAD_RATIO))
            .unwrap_or(OVERLOAD_LOAD_RATIO);
        let overloaded = load_ratio > node_overload_ceiling;
        eligible_load_sum += effective_load;
        eligible_cores_sum += cores;

        // Only eligible for direct LAN fast path if we have a verified `direct: true` probe.
        let Some(probe) = direct_peers.get(node.node_id.as_str()).filter(|p| p.direct) else {
            if !overloaded {
                has_healthy_non_direct = true;
            }
            continue;
        };

        // Load-first score matching `mesh-router.ts` (scaled by 100):
        //   CPU headroom: +4500 idle -> 0 at 100% -> -4000 * min(load_ratio - 1, 3) when overloaded
        //   Free slots:   +2500 * (free_slots / max_c)
        //   Free RAM:     +1500 * (free_ram / total_ram)
        //   Warm cache:   +1500 only when load_ratio <= 0.8 (never pins work onto a saturated box)
        //   LAN latency:  -(latency_ms * 2).min(500) tie-breaker
        let cpu_score = if load_ratio <= 1.0 {
            (4_500.0 * (1.0 - load_ratio)) as i64
        } else {
            (-4_000.0 * (load_ratio - 1.0).min(3.0)) as i64
        };
        let free_slots = max_c.saturating_sub(effective_jobs) as f64;
        let slot_score = (2_500.0 * (free_slots / max_c as f64)) as i64;
        let total_ram = node.capabilities.total_memory_mb.max(1) as f64;
        let free_ram = node
            .telemetry
            .as_ref()
            .map(|t| t.free_memory_mb as f64)
            .unwrap_or(total_ram * 0.5);
        let mem_score = (1_500.0 * (free_ram / total_ram).clamp(0.0, 1.0)) as i64;
        let is_warm = workspace_id.is_some_and(|ws| {
            node.telemetry
                .as_ref()
                .is_some_and(|t| t.warm_workspaces.iter().any(|w| w.as_str() == ws))
        });
        let warm_score = if load_ratio <= 0.8 && is_warm {
            1_500
        } else {
            0
        };
        let latency_penalty = ((probe.latency_ms as i64) * 2).min(500);
        let score = cpu_score + slot_score + mem_score + warm_score - latency_penalty;

        if overloaded {
            direct_overloaded.push((node, probe, score));
        } else {
            direct_healthy.push((node, probe, score));
        }
    }

    // Elastic cloud overflow: if aggregate cluster load crosses 85% (or every eligible peer is
    // overloaded) and this job can run on Cloudflare Containers, yield to the Hub so it bursts
    // to cloud instead of overcommitting local machines.
    let cluster_hot = eligible_cores_sum > 0.0
        && (eligible_load_sum / eligible_cores_sum) > CLUSTER_CLOUD_OVERFLOW_RATIO;
    let all_overloaded = direct_healthy.is_empty() && !has_healthy_non_direct;
    if (cluster_hot || all_overloaded) && can_use_container_fallback(constraints) {
        return None;
    }

    // If every direct LAN peer is overloaded, yield to the Hub when a healthy non-direct peer exists.
    let mut pool = if !direct_healthy.is_empty() {
        direct_healthy
    } else if has_healthy_non_direct {
        return None;
    } else {
        direct_overloaded
    };
    pool.sort_by(|a, b| {
        b.2.cmp(&a.2)
            .then_with(|| a.0.node_id.as_str().cmp(b.0.node_id.as_str()))
    });

    let (node, probe, _) = pool.first().copied()?;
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
    tokio::time::timeout(Duration::from_millis(400), fut)
        .await
        .ok()
        .flatten()
}

pub async fn try_local_metrics() -> Option<LocalMetricsSnapshot> {
    let bytes = local_http(Method::GET, "/local/metrics", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_nodes() -> Option<LocalNodesSnapshot> {
    let bytes = local_http(Method::GET, "/local/nodes", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_cache() -> Option<LocalCacheSnapshot> {
    let bytes = local_http(Method::GET, "/local/cache", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_jobs() -> Option<Vec<JobSummary>> {
    let bytes = local_http(Method::GET, "/local/jobs", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_events() -> Option<Vec<MeshEvent>> {
    let bytes = local_http(Method::GET, "/local/events", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

pub async fn try_local_transfers() -> Option<Vec<TransferRecord>> {
    let bytes = local_http(Method::GET, "/local/transfers", Bytes::new()).await?;
    serde_json::from_slice(&bytes).ok()
}

/// Awaitable loopback transfer publisher (takes <1ms on `127.0.0.1`; ensures `"done"`
/// records flush before short-lived CLI commands exit).
pub async fn emit_local_transfer(mut rec: TransferRecord) {
    if rec.ts_epoch_ms == 0 {
        rec.ts_epoch_ms = now_epoch_ms();
    }
    if let Ok(payload) = serde_json::to_vec(&rec) {
        let _ = local_http(Method::POST, "/local/transfers", Bytes::from(payload)).await;
    }
}

/// Non-blocking fire-and-forget transfer publisher to the local daemon (feeds `cloudbuild dash`).
pub fn emit_local_transfer_bg(mut rec: TransferRecord) {
    if rec.ts_epoch_ms == 0 {
        rec.ts_epoch_ms = now_epoch_ms();
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            if let Ok(payload) = serde_json::to_vec(&rec) {
                let _ = local_http(Method::POST, "/local/transfers", Bytes::from(payload)).await;
            }
        });
    }
}

/// Non-blocking fire-and-forget event publisher to the local daemon event bus (feeds `cloudbuild dash`).
pub fn emit_local_event_bg(
    kind: impl Into<String>,
    level: impl Into<String>,
    source: impl Into<String>,
    message: impl Into<String>,
) {
    let ev = MeshEvent {
        ts_epoch_ms: now_epoch_ms(),
        kind: kind.into(),
        level: level.into(),
        source: source.into(),
        message: message.into(),
    };
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            if let Ok(payload) = serde_json::to_vec(&ev) {
                let _ = local_http(Method::POST, "/local/events", Bytes::from(payload)).await;
            }
        });
    }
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
    NodesListResponse {
        nodes: snap.nodes,
        containers: snap.containers,
    }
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
                properties: Default::default(),
                max_concurrency: 4,
                protocol_version: PROTOCOL_VERSION,
                committed_cores: None,
                committed_memory_mb: None,
                min_free_ram_mb: None,
                max_load_ratio: None,
                low_priority: false,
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

    #[test]
    fn direct_router_prefers_lower_load_and_spreads_bursts() {
        let mut busy_mac = mk_node("mac-01", OsKind::Macos, false, &["rust"]);
        busy_mac.capabilities.cpu_cores = 20;
        busy_mac.capabilities.max_concurrency = 12;
        if let Some(t) = busy_mac.telemetry.as_mut() {
            t.load_avg_1m = 30.0; // overloaded (1.5x cores)
            t.warm_workspaces = vec![WorkspaceId::parse("rbe-slot-0").unwrap()];
        }

        let mut idle_mac = mk_node("mac-02", OsKind::Macos, false, &["rust"]);
        idle_mac.capabilities.cpu_cores = 10;
        idle_mac.capabilities.max_concurrency = 6;
        if let Some(t) = idle_mac.telemetry.as_mut() {
            t.load_avg_1m = 0.5;
        }

        let mut probes = BTreeMap::new();
        for (id, ip) in [
            ("mac-01", "10.0.0.11"),
            ("mac-02", "10.0.0.13"),
        ] {
            probes.insert(
                id.to_owned(),
                DirectPeerProbe {
                    base_url: format!("http://{ip}:9876"),
                    latency_ms: 15,
                    direct: true,
                    storage: true,
                    relay: true,
                },
            );
        }

        let c_mac = RouteConstraints {
            os: Some(OsKind::Macos),
            ..Default::default()
        };

        // Even with a warm workspace and more slots, overloaded mac-01 loses to idle mac-02!
        let hit = select_direct_peer(
            &[busy_mac.clone(), idle_mac.clone()],
            &probes,
            &c_mac,
            Some("rbe-slot-0"),
            Some("dev-laptop"),
        )
        .unwrap();
        assert_eq!(hit.node_id, "mac-02");

        // When both peers are idle, consecutive burst dispatches spread across both peers via inflight reservations!
        if let Some(t) = busy_mac.telemetry.as_mut() {
            t.load_avg_1m = 0.5;
            t.warm_workspaces.clear();
        }
        let mut inflight = HashMap::new();
        let mut picked = Vec::new();
        for _ in 0..4 {
            let h = select_direct_peer_with_inflight(
                &[busy_mac.clone(), idle_mac.clone()],
                &probes,
                &c_mac,
                None,
                Some("dev-laptop"),
                &inflight,
            )
            .unwrap();
            *inflight.entry(h.node_id.clone()).or_insert(0) += 1;
            picked.push(h.node_id);
        }
        assert!(picked.iter().any(|n| n == "mac-01"));
        assert!(picked.iter().any(|n| n == "mac-02"));
    }

    #[test]
    fn direct_router_yields_on_probes_and_honors_self_and_free_ram() {
        let mut mac_a = mk_node("mac-01", OsKind::Macos, false, &["rust"]);
        if let Some(t) = mac_a.telemetry.as_mut() {
            t.free_memory_mb = 4_096;
        }
        let mut mac_b = mk_node("mac-02", OsKind::Macos, false, &["rust"]);
        if let Some(t) = mac_b.telemetry.as_mut() {
            t.free_memory_mb = 32_768;
        }
        let mut probes = BTreeMap::new();
        for (id, ip) in [
            ("mac-01", "10.0.0.11"),
            ("mac-02", "10.0.0.13"),
        ] {
            probes.insert(
                id.to_owned(),
                DirectPeerProbe {
                    base_url: format!("http://{ip}:9876"),
                    latency_ms: 10,
                    direct: true,
                    storage: true,
                    relay: true,
                },
            );
        }

        // 1. Dynamic capability probes MUST yield to Hub (never bypass probe fan-out over LAN).
        let c_probed = RouteConstraints {
            os: Some(OsKind::Macos),
            probes: vec![cloudbuild_protocol::CapabilityProbe::parse_cli_spec("spock").unwrap()],
            ..Default::default()
        };
        assert!(
            select_direct_peer(
                &[mac_a.clone(), mac_b.clone()],
                &probes,
                &c_probed,
                None,
                None
            )
            .is_none()
        );

        // 2. `self_node_id` excludes the requesting host even when it is LAN-direct.
        let c_mac = RouteConstraints {
            os: Some(OsKind::Macos),
            ..Default::default()
        };
        let hit = select_direct_peer(
            &[mac_a.clone(), mac_b.clone()],
            &probes,
            &c_mac,
            None,
            Some("mac-02"),
        )
        .unwrap();
        assert_eq!(hit.node_id, "mac-01");

        // 3. `min_memory_mb` checks reported `free_memory_mb` (matching `mesh-router.ts`).
        let c_ram = RouteConstraints {
            os: Some(OsKind::Macos),
            min_memory_mb: Some(16_384),
            ..Default::default()
        };
        let hit = select_direct_peer(&[mac_a.clone(), mac_b.clone()], &probes, &c_ram, None, None)
            .unwrap();
        assert_eq!(hit.node_id, "mac-02");

        // 4. Elastic cloud overflow: when Linux cluster load exceeds 85%, a generic Linux job
        //    yields to Hub (`None`) so Cloudflare Containers absorb the overflow, while a GPU job
        //    (not cloud-compatible) still takes the direct LAN peer!
        let mut hot_linux = mk_node("linux_01", OsKind::Linux, true, &["cuda", "docker"]);
        hot_linux.capabilities.cpu_cores = 64;
        if let Some(t) = hot_linux.telemetry.as_mut() {
            t.load_avg_1m = 58.0; // 90.6% > 85% overflow threshold
        }
        let mut linux_probes = BTreeMap::new();
        linux_probes.insert(
            "linux_01".to_owned(),
            DirectPeerProbe {
                base_url: "http://10.0.0.12:9876".to_owned(),
                latency_ms: 8,
                direct: true,
                storage: true,
                relay: true,
            },
        );
        let c_linux = RouteConstraints {
            os: Some(OsKind::Linux),
            ..Default::default()
        };
        assert!(
            select_direct_peer(&[hot_linux.clone()], &linux_probes, &c_linux, None, None).is_none()
        );

        let c_gpu = RouteConstraints {
            os: Some(OsKind::Linux),
            gpu: true,
            ..Default::default()
        };
        let gpu_hit = select_direct_peer(&[hot_linux], &linux_probes, &c_gpu, None, None).unwrap();
        assert_eq!(gpu_hit.node_id, "linux_01");
    }

    #[test]
    fn direct_router_enforces_per_node_capacity_commitments() {
        let mut laptop = mk_node("mac-01", OsKind::Macos, false, &[]);
        laptop.capabilities.cpu_cores = 12;
        laptop.capabilities.max_load_ratio = Some(0.50); // laptop pauses at 50% load
        laptop.capabilities.min_free_ram_mb = Some(16_384); // keep 16 GiB free
        laptop.capabilities.committed_memory_mb = Some(24_576);
        if let Some(t) = laptop.telemetry.as_mut() {
            t.load_avg_1m = 7.2; // 60% > 50% laptop ceiling (even though < 125% cluster default)
            t.free_memory_mb = 20_000;
        }

        let mut studio = mk_node("mac-02", OsKind::Macos, false, &[]);
        studio.capabilities.cpu_cores = 20;
        if let Some(t) = studio.telemetry.as_mut() {
            t.load_avg_1m = 16.0; // 80%, still under 125% default ceiling
            t.free_memory_mb = 64_000;
        }

        let mut probes = BTreeMap::new();
        for (id, lat) in [("mac-01", 4), ("mac-02", 12)] {
            probes.insert(
                id.to_owned(),
                DirectPeerProbe {
                    base_url: format!("http://10.0.0.{lat}:9876"),
                    latency_ms: lat,
                    direct: true,
                    storage: true,
                    relay: true,
                },
            );
        }

        let c_macos = RouteConstraints {
            os: Some(OsKind::Macos),
            ..Default::default()
        };
        // Laptop crossed its own 0.50 max_load_ratio -> routes to studio!
        let picked = select_direct_peer(&[laptop.clone(), studio.clone()], &probes, &c_macos, None, None)
            .unwrap();
        assert_eq!(picked.node_id, "mac-02");

        // Drop laptop free RAM below its 16 GiB reserve -> laptop is completely excluded!
        let mut low_ram_laptop = laptop.clone();
        if let Some(t) = low_ram_laptop.telemetry.as_mut() {
            t.load_avg_1m = 1.0;
            t.free_memory_mb = 12_000;
        }
        assert!(select_direct_peer(&[low_ram_laptop], &probes, &c_macos, None, None).is_none());

        // Job requesting 32 GiB RAM skips laptop with committed_memory_mb = 24 GiB!
        let mut idle_laptop = laptop;
        if let Some(t) = idle_laptop.telemetry.as_mut() {
            t.load_avg_1m = 1.0;
            t.free_memory_mb = 40_000;
        }
        let c_big_ram = RouteConstraints {
            os: Some(OsKind::Macos),
            min_memory_mb: Some(32_768),
            ..Default::default()
        };
        assert!(select_direct_peer(&[idle_laptop], &probes, &c_big_ram, None, None).is_none());
    }
}
