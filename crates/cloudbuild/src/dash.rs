//! `cloudbuild dash` — Real-time Build Mesh Grafana-grade TUI (`ratatui` + `crossterm`)
//! with multi-series Braille time-series charts (Load, RAM %, Throughput Up/Down, LAN/Hub RTT),
//! compute gauges, tiered cache bar charts, live data transfers (`from ──▶ to`), cloud containers,
//! mouse navigation, and live SSE event streaming.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IsTerminal};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use cloudbuild_protocol::{CloudContainerSummary, NodeSummary};
use crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event as CEvent, KeyCode, KeyEventKind,
    KeyModifiers, MouseButton, MouseEventKind,
};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use http::{Method, Request};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols;
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Axis, Bar, BarChart, BarGroup, Block, BorderType, Borders, Cell, Chart, Clear, Dataset, Gauge,
    GraphType, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::client::fetch_mesh_nodes;
use crate::config::{Config, DEFAULT_RBE_LISTEN, HostConfig};
use crate::local_mesh::{
    DEFAULT_LOCAL_CONTROL_LISTEN, DirectPeerProbe, JobSummary, LiveStreamItem,
    LocalMetricsSnapshot, MeshEvent, TransferRecord, fetch_recent_jobs, try_local_cache,
    try_local_events, try_local_jobs, try_local_metrics, try_local_nodes, try_local_transfers,
};
use crate::relay::{ResolvedCacheTierInfo, build_tiered_cas, probe_http_health};

const MAX_DISPLAY_EVENTS: usize = 400;
const MAX_DISPLAY_TRANSFERS: usize = 160;
const SERIES_WINDOW: usize = 60; // 60 seconds rolling high-res window
const POLL_INTERVAL: Duration = Duration::from_millis(250);
const SPINNER_FRAMES: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const EVENT_FILTERS: &[&str] = &["all", "cache", "route", "job", "node", "system"];

// Grafana-inspired dark telemetry palette
const ACCENT: Color = Color::Rgb(249, 115, 22);
const CYAN: Color = Color::Rgb(56, 189, 248);
const GREEN: Color = Color::Rgb(74, 222, 128);
const YELLOW: Color = Color::Rgb(250, 204, 21);
const MAGENTA: Color = Color::Rgb(192, 132, 252);
const BLUE: Color = Color::Rgb(96, 165, 250);
const TEAL: Color = Color::Rgb(45, 212, 191);
const RED: Color = Color::Rgb(248, 113, 113);
const MUTED: Color = Color::Rgb(113, 113, 122);
const BORDER_DIM: Color = Color::Rgb(63, 63, 70);
const ROW_HI_BG: Color = Color::Rgb(39, 39, 46);
const TEXT_HI: Color = Color::Rgb(244, 244, 245);
const TEXT_SUB: Color = Color::Rgb(180, 180, 190);

const SERIES_COLORS: &[Color] = &[CYAN, GREEN, ACCENT, MAGENTA, YELLOW, TEAL, BLUE];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveTab {
    Overview,
    Metrics,
    Fleet,
    Transfers,
    Logs,
}

impl ActiveTab {
    fn index(self) -> usize {
        match self {
            Self::Overview => 0,
            Self::Metrics => 1,
            Self::Fleet => 2,
            Self::Transfers => 3,
            Self::Logs => 4,
        }
    }

    fn from_index(i: usize) -> Self {
        match i % 5 {
            0 => Self::Overview,
            1 => Self::Metrics,
            2 => Self::Fleet,
            3 => Self::Transfers,
            _ => Self::Logs,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FocusPane {
    Fleet,
    Events,
    Transfers,
}

impl FocusPane {
    fn next(self) -> Self {
        match self {
            Self::Fleet => Self::Events,
            Self::Events => Self::Transfers,
            Self::Transfers => Self::Fleet,
        }
    }

    fn prev(self) -> Self {
        match self {
            Self::Fleet => Self::Transfers,
            Self::Events => Self::Fleet,
            Self::Transfers => Self::Events,
        }
    }
}

#[derive(Default, Clone)]
struct RingSeries {
    points: VecDeque<f64>,
}

impl RingSeries {
    fn from_tail(slice: &[f64]) -> Self {
        let start = slice.len().saturating_sub(SERIES_WINDOW);
        let mut points = VecDeque::with_capacity(SERIES_WINDOW);
        for &v in &slice[start..] {
            points.push_back(v);
        }
        Self { points }
    }

    fn push(&mut self, v: f64) {
        if self.points.is_empty() {
            // Seed a short baseline so charts render crisp lines immediately on frame 1.
            for _ in 0..4 {
                self.points.push_back(v);
            }
        } else {
            if self.points.len() >= SERIES_WINDOW {
                self.points.pop_front();
            }
            self.points.push_back(v);
        }
    }

    fn as_xy(&self) -> Vec<(f64, f64)> {
        let len = self.points.len();
        let start = SERIES_WINDOW.saturating_sub(len);
        self.points
            .iter()
            .enumerate()
            .map(|(i, &v)| ((start + i) as f64, v))
            .collect()
    }

    fn last(&self) -> f64 {
        self.points.back().copied().unwrap_or(0.0)
    }

    fn max(&self) -> f64 {
        self.points.iter().copied().fold(0.0_f64, f64::max)
    }
}

enum DashMsg {
    Snapshot {
        nodes: Vec<NodeSummary>,
        containers: Vec<CloudContainerSummary>,
        direct_peers: BTreeMap<String, DirectPeerProbe>,
        tiers: Vec<ResolvedCacheTierInfo>,
        jobs: Vec<JobSummary>,
        transfers: Vec<TransferRecord>,
        metrics: Option<Box<LocalMetricsSnapshot>>,
        rbe_up: bool,
        control_up: bool,
        upstream_rtt_ms: Option<u64>,
    },
    Event(MeshEvent),
    Transfer(TransferRecord),
}

struct DashApp {
    host_label: String,
    self_node_id: Option<String>,
    tab: ActiveTab,
    focus: FocusPane,
    show_help: bool,
    paused: bool,
    nodes: Vec<NodeSummary>,
    containers: Vec<CloudContainerSummary>,
    direct_peers: BTreeMap<String, DirectPeerProbe>,
    tiers: Vec<ResolvedCacheTierInfo>,
    jobs: Vec<JobSummary>,
    events: VecDeque<MeshEvent>,
    transfers: VecDeque<TransferRecord>,
    table_state: TableState,
    event_scroll: usize,
    transfer_scroll: usize,
    filter_idx: usize,
    tick: usize,
    last_sample: Instant,
    // Directional byte accumulators for current 1s sample bucket
    up_bytes_bucket: u64,
    down_bytes_bucket: u64,
    cache_bytes_bucket: u64,
    // Multi-series Grafana time-series buffers (60s rolling)
    node_load_series: BTreeMap<String, RingSeries>,
    node_ram_pct_series: BTreeMap<String, RingSeries>,
    peer_rtt_series: BTreeMap<String, RingSeries>,
    hub_rtt_series: RingSeries,
    up_kib_series: RingSeries,
    down_kib_series: RingSeries,
    cache_kib_series: RingSeries,
    jobs_series: RingSeries,
    throughput_spark: VecDeque<u64>,
    rbe_up: bool,
    control_up: bool,
    upstream_rtt_ms: Option<u64>,
    cache_hits: u64,
    cache_stores: u64,
    lan_routes: u64,
    total_transferred_bytes: u64,
    seeded_once: bool,
    daemon_metrics_active: bool,
    // Interactive mouse hit boxes
    tab_bar_rect: Rect,
    fleet_rect: Rect,
    events_rect: Rect,
    transfers_rect: Rect,
}

impl DashApp {
    fn new(host_label: String, self_node_id: Option<String>) -> Self {
        let mut table_state = TableState::default();
        table_state.select(Some(0));
        let mut throughput_spark = VecDeque::with_capacity(SERIES_WINDOW);
        for _ in 0..SERIES_WINDOW {
            throughput_spark.push_back(0);
        }
        Self {
            host_label,
            self_node_id,
            tab: ActiveTab::Overview,
            focus: FocusPane::Fleet,
            show_help: false,
            paused: false,
            nodes: Vec::new(),
            containers: Vec::new(),
            direct_peers: BTreeMap::new(),
            tiers: Vec::new(),
            jobs: Vec::new(),
            events: VecDeque::new(),
            transfers: VecDeque::new(),
            table_state,
            event_scroll: 0,
            transfer_scroll: 0,
            filter_idx: 0,
            tick: 0,
            last_sample: Instant::now(),
            up_bytes_bucket: 0,
            down_bytes_bucket: 0,
            cache_bytes_bucket: 0,
            node_load_series: BTreeMap::new(),
            node_ram_pct_series: BTreeMap::new(),
            peer_rtt_series: BTreeMap::new(),
            hub_rtt_series: RingSeries::default(),
            up_kib_series: RingSeries::default(),
            down_kib_series: RingSeries::default(),
            cache_kib_series: RingSeries::default(),
            jobs_series: RingSeries::default(),
            throughput_spark,
            rbe_up: false,
            control_up: false,
            upstream_rtt_ms: None,
            cache_hits: 0,
            cache_stores: 0,
            lan_routes: 0,
            total_transferred_bytes: 0,
            seeded_once: false,
            daemon_metrics_active: false,
            tab_bar_rect: Rect::default(),
            fleet_rect: Rect::default(),
            events_rect: Rect::default(),
            transfers_rect: Rect::default(),
        }
    }

    fn total_fleet_rows(&self) -> usize {
        self.nodes.len() + self.containers.len()
    }

    fn active_jobs_total(&self) -> u32 {
        self.nodes
            .iter()
            .filter(|n| n.online)
            .map(|n| n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0))
            .sum::<u32>()
            + self
                .containers
                .iter()
                .map(|c| c.active_sessions)
                .sum::<u32>()
    }

    fn max_slots_total(&self) -> u32 {
        self.nodes
            .iter()
            .filter(|n| n.online)
            .map(|n| n.capabilities.max_concurrency)
            .sum::<u32>()
            + self.containers.len() as u32
    }

    fn sample_metrics_now(&mut self) {
        self.last_sample = Instant::now();
        self.seeded_once = true;

        for n in &self.nodes {
            if !n.online {
                continue;
            }
            let id = n.node_id.as_str().to_owned();
            if let Some(t) = &n.telemetry {
                self.node_load_series
                    .entry(id.clone())
                    .or_default()
                    .push(t.load_avg_1m as f64);
                if n.capabilities.total_memory_mb > 0 {
                    let used = n
                        .capabilities
                        .total_memory_mb
                        .saturating_sub(t.free_memory_mb);
                    let pct = (used as f64 / n.capabilities.total_memory_mb as f64) * 100.0;
                    self.node_ram_pct_series
                        .entry(id)
                        .or_default()
                        .push(pct.clamp(0.0, 100.0));
                }
            }
        }

        for (id, probe) in &self.direct_peers {
            if probe.direct {
                self.peer_rtt_series
                    .entry(id.clone())
                    .or_default()
                    .push(probe.latency_ms as f64);
            }
        }
        if let Some(ms) = self.upstream_rtt_ms {
            self.hub_rtt_series.push(ms as f64);
        }

        let up_kib = self.up_bytes_bucket as f64 / 1024.0;
        let down_kib = self.down_bytes_bucket as f64 / 1024.0;
        let cache_kib = self.cache_bytes_bucket as f64 / 1024.0;
        let total_kib =
            (self.up_bytes_bucket + self.down_bytes_bucket + self.cache_bytes_bucket) / 1024;
        self.up_bytes_bucket = 0;
        self.down_bytes_bucket = 0;
        self.cache_bytes_bucket = 0;

        self.up_kib_series.push(up_kib);
        self.down_kib_series.push(down_kib);
        self.cache_kib_series.push(cache_kib);
        self.jobs_series.push(self.active_jobs_total() as f64);

        if self.throughput_spark.len() >= SERIES_WINDOW {
            self.throughput_spark.pop_front();
        }
        self.throughput_spark.push_back(total_kib);
    }

    fn apply_daemon_metrics(&mut self, m: LocalMetricsSnapshot) {
        self.daemon_metrics_active = true;
        self.seeded_once = true;
        self.node_load_series = m
            .node_load
            .into_iter()
            .map(|(k, v)| (k, RingSeries::from_tail(&v)))
            .collect();
        self.node_ram_pct_series = m
            .node_ram_pct
            .into_iter()
            .map(|(k, v)| (k, RingSeries::from_tail(&v)))
            .collect();
        self.peer_rtt_series = m
            .peer_rtt_ms
            .into_iter()
            .map(|(k, v)| (k, RingSeries::from_tail(&v)))
            .collect();
        self.hub_rtt_series = RingSeries::from_tail(&m.hub_rtt_ms);
        self.up_kib_series = RingSeries::from_tail(&m.up_kib);
        self.down_kib_series = RingSeries::from_tail(&m.down_kib);
        self.cache_kib_series = RingSeries::from_tail(&m.cache_kib);
        self.jobs_series = RingSeries::from_tail(&m.active_jobs);

        self.throughput_spark.clear();
        let start = m.throughput_spark.len().saturating_sub(SERIES_WINDOW);
        let slice = &m.throughput_spark[start..];
        let pad = SERIES_WINDOW.saturating_sub(slice.len());
        for _ in 0..pad {
            self.throughput_spark.push_back(0);
        }
        for &v in slice {
            self.throughput_spark.push_back(v);
        }

        self.cache_hits = m.cache_hits;
        self.cache_stores = m.cache_stores;
        self.lan_routes = m.lan_routes;
        self.total_transferred_bytes = m.total_transferred_bytes;
    }

    fn apply_msg(&mut self, msg: DashMsg) {
        match msg {
            DashMsg::Snapshot {
                nodes,
                containers,
                direct_peers,
                tiers,
                jobs,
                transfers,
                metrics,
                rbe_up,
                control_up,
                upstream_rtt_ms,
            } => {
                self.nodes = nodes;
                self.containers = containers;
                self.direct_peers = direct_peers;
                self.tiers = tiers;
                self.jobs = jobs;
                for tr in transfers {
                    self.upsert_transfer(tr);
                }
                if let Some(m) = metrics {
                    self.apply_daemon_metrics(*m);
                }
                self.rbe_up = rbe_up;
                self.control_up = control_up;
                self.upstream_rtt_ms = upstream_rtt_ms;
                self.clamp_selection();
            }
            DashMsg::Event(ev) => self.push_event(ev),
            DashMsg::Transfer(tr) => self.upsert_transfer(tr),
        }
    }

    fn tick_metrics(&mut self) {
        if self.daemon_metrics_active {
            return;
        }
        if (!self.seeded_once && !self.nodes.is_empty())
            || self.last_sample.elapsed() >= Duration::from_secs(1)
        {
            self.sample_metrics_now();
        }
    }

    fn push_event(&mut self, ev: MeshEvent) {
        if ev.kind == "cache" {
            if ev.message.starts_with("HIT ") {
                self.cache_hits += 1;
            } else if ev.message.starts_with("STORE ") {
                self.cache_stores += 1;
            }
        } else if ev.kind == "route" && ev.message.contains("direct LAN") {
            self.lan_routes += 1;
        }
        if self.events.len() >= MAX_DISPLAY_EVENTS {
            self.events.pop_back();
        }
        self.events.push_front(ev);
        if self.paused && self.event_scroll < self.events.len().saturating_sub(1) {
            self.event_scroll += 1;
        }
    }

    fn record_transfer_bytes(&mut self, tr: &TransferRecord, delta: u64, is_update: bool) {
        if delta == 0 {
            return;
        }
        self.total_transferred_bytes = self.total_transferred_bytes.saturating_add(delta);
        // Only plot live traffic on the per-second throughput curve (avoid giant fake startup spike
        // from replaying historical transfers that completed minutes ago).
        let age_ms = now_ms().saturating_sub(tr.ts_epoch_ms);
        if !is_update && age_ms > 5_000 {
            return;
        }
        if tr.kind == "cache" {
            self.cache_bytes_bucket = self.cache_bytes_bucket.saturating_add(delta);
        } else if tr.from == "local" {
            self.up_bytes_bucket = self.up_bytes_bucket.saturating_add(delta);
        } else {
            self.down_bytes_bucket = self.down_bytes_bucket.saturating_add(delta);
        }
    }

    fn upsert_transfer(&mut self, tr: TransferRecord) {
        if let Some(pos) = self.transfers.iter().position(|t| t.id == tr.id) {
            let prev_bytes = self.transfers[pos].bytes;
            if tr.bytes > prev_bytes {
                self.record_transfer_bytes(&tr, tr.bytes - prev_bytes, true);
            }
            self.transfers[pos] = tr;
        } else {
            self.record_transfer_bytes(&tr, tr.bytes, false);
            if self.transfers.len() >= MAX_DISPLAY_TRANSFERS {
                self.transfers.pop_back();
            }
            self.transfers.push_front(tr);
            if self.paused && self.transfer_scroll < self.transfers.len().saturating_sub(1) {
                self.transfer_scroll += 1;
            }
        }
    }

    fn clamp_selection(&mut self) {
        let len = self.total_fleet_rows();
        if len == 0 {
            self.table_state.select(None);
        } else {
            let cur = self.table_state.selected().unwrap_or(0);
            self.table_state
                .select(Some(cur.min(len.saturating_sub(1))));
        }
        self.event_scroll = self.event_scroll.min(self.events.len().saturating_sub(1));
        self.transfer_scroll = self
            .transfer_scroll
            .min(self.transfers.len().saturating_sub(1));
    }

    fn move_down(&mut self, step: usize) {
        match (self.tab, self.focus) {
            (ActiveTab::Fleet, _) | (ActiveTab::Overview, FocusPane::Fleet) => {
                let len = self.total_fleet_rows();
                if len == 0 {
                    return;
                }
                let cur = self.table_state.selected().unwrap_or(0);
                self.table_state.select(Some((cur + step) % len));
            }
            (ActiveTab::Logs, _) | (ActiveTab::Overview, FocusPane::Events) => {
                // Tail-ordered (latest at bottom): down moves closer to live bottom (scroll -> 0)
                self.event_scroll = self.event_scroll.saturating_sub(step);
            }
            (ActiveTab::Transfers, _) | (ActiveTab::Overview, FocusPane::Transfers) => {
                self.transfer_scroll = self.transfer_scroll.saturating_sub(step);
            }
            (ActiveTab::Metrics, _) => {
                let len = self.total_fleet_rows();
                if len > 0 {
                    let cur = self.table_state.selected().unwrap_or(0);
                    self.table_state.select(Some((cur + step) % len));
                }
            }
        }
    }

    fn move_up(&mut self, step: usize) {
        match (self.tab, self.focus) {
            (ActiveTab::Fleet, _) | (ActiveTab::Overview, FocusPane::Fleet) => {
                let len = self.total_fleet_rows();
                if len == 0 {
                    return;
                }
                let cur = self.table_state.selected().unwrap_or(0);
                let next = if cur >= step {
                    cur - step
                } else {
                    len.saturating_sub(1)
                };
                self.table_state.select(Some(next));
            }
            (ActiveTab::Logs, _) | (ActiveTab::Overview, FocusPane::Events) => {
                // Tail-ordered (latest at bottom): up scrolls back into older history
                let max = self.events.len().saturating_sub(1);
                self.event_scroll = (self.event_scroll + step).min(max);
            }
            (ActiveTab::Transfers, _) | (ActiveTab::Overview, FocusPane::Transfers) => {
                let max = self.transfers.len().saturating_sub(1);
                self.transfer_scroll = (self.transfer_scroll + step).min(max);
            }
            (ActiveTab::Metrics, _) => {
                let len = self.total_fleet_rows();
                if len > 0 {
                    let cur = self.table_state.selected().unwrap_or(0);
                    let next = if cur >= step {
                        cur - step
                    } else {
                        len.saturating_sub(1)
                    };
                    self.table_state.select(Some(next));
                }
            }
        }
    }

    fn jump_top(&mut self) {
        match (self.tab, self.focus) {
            (ActiveTab::Fleet, _) | (ActiveTab::Overview, FocusPane::Fleet) => {
                if self.total_fleet_rows() > 0 {
                    self.table_state.select(Some(0));
                }
            }
            (ActiveTab::Logs, _) | (ActiveTab::Overview, FocusPane::Events) => {
                self.event_scroll = self.events.len().saturating_sub(1);
            }
            (ActiveTab::Transfers, _) | (ActiveTab::Overview, FocusPane::Transfers) => {
                self.transfer_scroll = self.transfers.len().saturating_sub(1);
            }
            (ActiveTab::Metrics, _) => {}
        }
    }

    fn jump_bottom(&mut self) {
        match (self.tab, self.focus) {
            (ActiveTab::Fleet, _) | (ActiveTab::Overview, FocusPane::Fleet) => {
                let len = self.total_fleet_rows();
                if len > 0 {
                    self.table_state.select(Some(len - 1));
                }
            }
            (ActiveTab::Logs, _) | (ActiveTab::Overview, FocusPane::Events) => {
                self.event_scroll = 0;
            }
            (ActiveTab::Transfers, _) | (ActiveTab::Overview, FocusPane::Transfers) => {
                self.transfer_scroll = 0;
            }
            (ActiveTab::Metrics, _) => {}
        }
    }

    fn active_filter(&self) -> &'static str {
        EVENT_FILTERS[self.filter_idx % EVENT_FILTERS.len()]
    }

    fn cycle_filter(&mut self) {
        self.filter_idx = (self.filter_idx + 1) % EVENT_FILTERS.len();
        self.event_scroll = 0;
    }

    fn selected_node_probe_target(&self) -> Option<(String, String)> {
        let idx = self.table_state.selected()?;
        let n = self.nodes.get(idx)?;
        let url = n
            .capabilities
            .storage
            .as_ref()
            .map(|s| s.url.clone())
            .or_else(|| n.capabilities.relay.as_ref().map(|r| r.url.clone()))?;
        Some((n.node_id.as_str().to_owned(), url))
    }
}

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let mut stdout = io::stdout();
        let _ = execute!(stdout, DisableMouseCapture, LeaveAlternateScreen);
    }
}

async fn check_tcp_open(addr: &str) -> bool {
    matches!(
        tokio::time::timeout(Duration::from_millis(60), TcpStream::connect(addr)).await,
        Ok(Ok(_))
    )
}

async fn poll_snapshot(cfg: &Config, host: &HostConfig, force_hub: bool) -> DashMsg {
    let rbe_addr = cfg
        .rbe
        .as_ref()
        .map(|r| r.listen.as_str())
        .unwrap_or(DEFAULT_RBE_LISTEN);

    let (rbe_up, local_nodes, local_cache, local_jobs, local_xfers, local_metrics) = if !force_hub {
        tokio::join!(
            check_tcp_open(rbe_addr),
            try_local_nodes(),
            try_local_cache(),
            try_local_jobs(),
            try_local_transfers(),
            try_local_metrics(),
        )
    } else {
        (check_tcp_open(rbe_addr).await, None, None, None, None, None)
    };

    let mut control_up = false;
    let mut nodes = Vec::new();
    let mut containers = Vec::new();
    let mut direct_peers = BTreeMap::new();
    let mut upstream_rtt_ms = None;

    if let Some(snap) = local_nodes {
        control_up = true;
        nodes = snap.nodes;
        containers = snap.containers;
        direct_peers = snap.direct_peers;
        upstream_rtt_ms = snap.upstream_rtt_ms;
    } else if let Ok(resp) = fetch_mesh_nodes(host).await {
        nodes = resp.nodes;
        containers = resp.containers;
    }

    let tiers = if let Some(c) = local_cache {
        control_up = true;
        c.tiers
    } else {
        let self_node = cfg
            .agent
            .as_ref()
            .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));
        build_tiered_cas(cfg, host, self_node.as_deref())
            .await
            .map(|(_, t)| t)
            .unwrap_or_default()
    };

    let jobs = if let Some(j) = local_jobs {
        control_up = true;
        j
    } else {
        fetch_recent_jobs(host, 20).await.unwrap_or_default()
    };

    let transfers = local_xfers.unwrap_or_default();
    if local_metrics.is_some() {
        control_up = true;
    }

    DashMsg::Snapshot {
        nodes,
        containers,
        direct_peers,
        tiers,
        jobs,
        transfers,
        metrics: local_metrics.map(Box::new),
        rbe_up,
        control_up,
        upstream_rtt_ms,
    }
}

async fn spawn_sse_listener(tx: mpsc::UnboundedSender<DashMsg>, replay_history: bool) {
    if replay_history {
        if let Some(history) = try_local_events().await {
            for ev in history {
                let _ = tx.send(DashMsg::Event(ev));
            }
        }
        if let Some(xfers) = try_local_transfers().await {
            for tr in xfers {
                let _ = tx.send(DashMsg::Transfer(tr));
            }
        }
    }

    let addr = std::env::var("CLOUDBUILD_LOCAL_CONTROL")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_LOCAL_CONTROL_LISTEN.to_owned());

    loop {
        if let Ok(tcp) = TcpStream::connect(&addr).await
            && let Ok((mut sender, conn)) =
                hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await
        {
            tokio::spawn(async move {
                let _ = conn.await;
            });
            if let Ok(req) = Request::builder()
                .method(Method::GET)
                .uri("/local/events/stream")
                .header(http::header::HOST, &addr)
                .header(http::header::ACCEPT, "text/event-stream")
                .body(Empty::<bytes::Bytes>::new())
                && let Ok(resp) = sender.send_request(req).await
                && resp.status().is_success()
            {
                let mut body = resp.into_body();
                let mut buf = String::new();
                while let Some(frame_res) = body.frame().await {
                    let Ok(frame) = frame_res else {
                        break;
                    };
                    if let Some(chunk) = frame.data_ref() {
                        buf.push_str(&String::from_utf8_lossy(chunk));
                        while let Some(pos) = buf.find('\n') {
                            let line = buf[..pos].trim_end_matches('\r').to_owned();
                            buf.drain(..=pos);
                            if let Some(data) = line.strip_prefix("data:") {
                                let raw = data.trim();
                                if let Ok(item) = serde_json::from_str::<LiveStreamItem>(raw) {
                                    let msg = match item {
                                        LiveStreamItem::Event(ev) => DashMsg::Event(ev),
                                        LiveStreamItem::Transfer(tr) => DashMsg::Transfer(tr),
                                    };
                                    if tx.send(msg).is_err() {
                                        return;
                                    }
                                } else if let Ok(ev) = serde_json::from_str::<MeshEvent>(raw)
                                    && tx.send(DashMsg::Event(ev)).is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Entrypoint for `cloudbuild dash` (interactive TUI, or live NDJSON stream when `--json` or non-TTY).
pub async fn run_dash(
    cfg: Config,
    host_name: String,
    host: HostConfig,
    json_mode: bool,
) -> Result<i32> {
    if json_mode || !io::stdout().is_terminal() {
        return run_dash_ndjson(cfg, host).await;
    }

    let orig_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let mut out = io::stdout();
        let _ = execute!(out, DisableMouseCapture, LeaveAlternateScreen);
        orig_hook(info);
    }));

    let host_label = format!("{} · {}", host_name, host.url);
    let self_node_id = cfg
        .agent
        .as_ref()
        .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));
    let mut app = DashApp::new(host_label, self_node_id);

    // Instant pre-hydration from the local daemon (<5ms on loopback) BEFORE frame 0 draws,
    // so every Braille graph, fleet row, transfer, and event is already populated on startup!
    if let Ok((snap, history)) = tokio::time::timeout(Duration::from_millis(450), async {
        tokio::join!(poll_snapshot(&cfg, &host, false), try_local_events())
    })
    .await
    {
        app.apply_msg(snap);
        if let Some(evs) = history {
            for ev in evs {
                app.push_event(ev);
            }
        }
    }

    let (tx, mut rx) = mpsc::unbounded_channel::<DashMsg>();
    let (refresh_tx, mut refresh_rx) = mpsc::unbounded_channel::<bool>();

    let tx_poll = tx.clone();
    let cfg_poll = cfg.clone();
    let host_poll = host.clone();
    let poll_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(POLL_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let force = tokio::select! {
                _ = ticker.tick() => false,
                req = refresh_rx.recv() => match req {
                    Some(f) => f,
                    None => break,
                }
            };
            let snap = poll_snapshot(&cfg_poll, &host_poll, force).await;
            if tx_poll.send(snap).is_err() {
                break;
            }
        }
    });

    let tx_ping = tx.clone();
    let sse_task = tokio::spawn(spawn_sse_listener(tx, false));

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let _guard = TerminalGuard;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    loop {
        while let Ok(msg) = rx.try_recv() {
            app.apply_msg(msg);
        }
        app.tick_metrics();

        terminal.draw(|f| draw_ui(f, &mut app))?;

        if event::poll(Duration::from_millis(60))? {
            match event::read()? {
                CEvent::Key(key) if key.kind == KeyEventKind::Press => {
                    if app.show_help {
                        match key.code {
                            KeyCode::Char('?') | KeyCode::Esc | KeyCode::Char('q') => {
                                app.show_help = false;
                            }
                            _ => {}
                        }
                    } else {
                        match key.code {
                            KeyCode::Char('q') | KeyCode::Esc => break,
                            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                                break;
                            }
                            KeyCode::Char('?') => app.show_help = true,
                            KeyCode::Char('1') => app.tab = ActiveTab::Overview,
                            KeyCode::Char('2') => app.tab = ActiveTab::Metrics,
                            KeyCode::Char('3') => app.tab = ActiveTab::Fleet,
                            KeyCode::Char('4') => app.tab = ActiveTab::Transfers,
                            KeyCode::Char('5') => app.tab = ActiveTab::Logs,
                            KeyCode::Tab => app.focus = app.focus.next(),
                            KeyCode::BackTab => app.focus = app.focus.prev(),
                            KeyCode::Down | KeyCode::Char('j') => app.move_down(1),
                            KeyCode::Up | KeyCode::Char('k') => app.move_up(1),
                            KeyCode::PageDown => app.move_down(8),
                            KeyCode::PageUp => app.move_up(8),
                            KeyCode::Char('g') | KeyCode::Home => app.jump_top(),
                            KeyCode::Char('G') | KeyCode::End => app.jump_bottom(),
                            KeyCode::Char(' ') => app.paused = !app.paused,
                            KeyCode::Char('f') => app.cycle_filter(),
                            KeyCode::Char('c') => {
                                app.events.clear();
                                app.transfers.clear();
                                app.event_scroll = 0;
                                app.transfer_scroll = 0;
                            }
                            KeyCode::Char('r') => {
                                let _ = refresh_tx.send(true);
                                app.push_event(MeshEvent {
                                    ts_epoch_ms: now_ms(),
                                    kind: "system".to_owned(),
                                    level: "info".to_owned(),
                                    source: "dash".to_owned(),
                                    message: "forced live hub & peer probe".to_owned(),
                                });
                            }
                            KeyCode::Char('p') => {
                                if let Some((node_id, url)) = app.selected_node_probe_target() {
                                    let tx_p = tx_ping.clone();
                                    tokio::spawn(async move {
                                        let health =
                                            format!("{}/healthz", url.trim_end_matches('/'));
                                        let res = probe_http_health(&health, None, 1500).await;
                                        let (level, msg) = match res {
                                            Some(ms) => {
                                                ("ok", format!("LAN probe {url} -> {ms}ms"))
                                            }
                                            None => {
                                                ("warn", format!("LAN probe {url} -> unreachable"))
                                            }
                                        };
                                        let _ = tx_p.send(DashMsg::Event(MeshEvent {
                                            ts_epoch_ms: now_ms(),
                                            kind: "route".to_owned(),
                                            level: level.to_owned(),
                                            source: node_id,
                                            message: msg,
                                        }));
                                    });
                                }
                            }
                            _ => {}
                        }
                    }
                }
                CEvent::Mouse(m) if !app.show_help => match m.kind {
                    MouseEventKind::Down(MouseButton::Left) => {
                        let col = m.column;
                        let row = m.row;
                        if point_in(app.tab_bar_rect, col, row) {
                            let rel_x = col.saturating_sub(app.tab_bar_rect.x);
                            let idx = (rel_x / 13).min(4) as usize;
                            app.tab = ActiveTab::from_index(idx);
                        } else if point_in(app.fleet_rect, col, row) {
                            app.focus = FocusPane::Fleet;
                            let inner_y = row.saturating_sub(app.fleet_rect.y + 2) as usize;
                            if inner_y < app.total_fleet_rows() {
                                app.table_state.select(Some(inner_y));
                            }
                        } else if point_in(app.events_rect, col, row) {
                            app.focus = FocusPane::Events;
                        } else if point_in(app.transfers_rect, col, row) {
                            app.focus = FocusPane::Transfers;
                        }
                    }
                    MouseEventKind::ScrollDown => {
                        if point_in(app.fleet_rect, m.column, m.row) {
                            app.focus = FocusPane::Fleet;
                        } else if point_in(app.events_rect, m.column, m.row) {
                            app.focus = FocusPane::Events;
                        } else if point_in(app.transfers_rect, m.column, m.row) {
                            app.focus = FocusPane::Transfers;
                        }
                        app.move_down(2);
                    }
                    MouseEventKind::ScrollUp => {
                        if point_in(app.fleet_rect, m.column, m.row) {
                            app.focus = FocusPane::Fleet;
                        } else if point_in(app.events_rect, m.column, m.row) {
                            app.focus = FocusPane::Events;
                        } else if point_in(app.transfers_rect, m.column, m.row) {
                            app.focus = FocusPane::Transfers;
                        }
                        app.move_up(2);
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        app.tick = app.tick.wrapping_add(1);
    }

    poll_task.abort();
    sse_task.abort();
    Ok(0)
}

async fn run_dash_ndjson(cfg: Config, host: HostConfig) -> Result<i32> {
    let (tx, mut rx) = mpsc::unbounded_channel::<DashMsg>();
    let tx_sse = tx.clone();
    let sse_task = tokio::spawn(spawn_sse_listener(tx_sse, true));
    let poll_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            ticker.tick().await;
            let snap = poll_snapshot(&cfg, &host, false).await;
            if tx.send(snap).is_err() {
                break;
            }
        }
    });

    #[derive(Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum StreamLine {
        Snapshot {
            nodes: Vec<NodeSummary>,
            containers: Vec<CloudContainerSummary>,
            direct_peers: BTreeMap<String, DirectPeerProbe>,
            tiers: Vec<ResolvedCacheTierInfo>,
            jobs: Vec<JobSummary>,
            transfers: Vec<TransferRecord>,
            rbe_up: bool,
            control_up: bool,
        },
        Event {
            event: MeshEvent,
        },
        Transfer {
            transfer: TransferRecord,
        },
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            msg = rx.recv() => match msg {
                Some(DashMsg::Snapshot { nodes, containers, direct_peers, tiers, jobs, transfers, rbe_up, control_up, .. }) => {
                    println!("{}", serde_json::to_string(&StreamLine::Snapshot {
                        nodes, containers, direct_peers, tiers, jobs, transfers, rbe_up, control_up
                    })?);
                }
                Some(DashMsg::Event(event)) => {
                    println!("{}", serde_json::to_string(&StreamLine::Event { event })?);
                }
                Some(DashMsg::Transfer(transfer)) => {
                    println!("{}", serde_json::to_string(&StreamLine::Transfer { transfer })?);
                }
                None => break,
            }
        }
    }

    poll_task.abort();
    sse_task.abort();
    Ok(0)
}

fn draw_ui(f: &mut ratatui::Frame<'_>, app: &mut DashApp) {
    let area = f.area();
    app.fleet_rect = Rect::default();
    app.events_rect = Rect::default();
    app.transfers_rect = Rect::default();

    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3), // Brand + 5 view tabs
            Constraint::Length(3), // Compact Grafana KPI strip
            Constraint::Min(12),   // Active view body (vertically stacked!)
            Constraint::Length(1), // Footer keybinds
        ])
        .split(area);

    draw_top_bar(f, app, root[0]);
    draw_telemetry_strip(f, app, root[1]);

    match app.tab {
        ActiveTab::Overview => draw_overview(f, app, root[2]),
        ActiveTab::Metrics => draw_metrics_tab(f, app, root[2]),
        ActiveTab::Fleet => draw_fleet_tab(f, app, root[2]),
        ActiveTab::Transfers => draw_transfers_tab(f, app, root[2]),
        ActiveTab::Logs => draw_logs_tab(f, app, root[2]),
    }

    draw_footer(f, app, root[3]);

    if app.show_help {
        draw_help_modal(f, area);
    }
}

fn draw_top_bar(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Min(32), Constraint::Length(67)])
        .split(area);

    app.tab_bar_rect = cols[1];

    let spinner = if app.paused {
        "⏸"
    } else {
        SPINNER_FRAMES[app.tick % SPINNER_FRAMES.len()]
    };
    let rbe_dot = if app.rbe_up {
        Span::styled("RBE ●", Style::default().fg(GREEN))
    } else {
        Span::styled("RBE ○", Style::default().fg(MUTED))
    };
    let lan_dot = if app.control_up {
        Span::styled("LAN ●", Style::default().fg(CYAN))
    } else {
        Span::styled("LAN ○", Style::default().fg(MUTED))
    };
    let paused_pill = if app.paused {
        Span::styled(
            " PAUSED ",
            Style::default()
                .bg(YELLOW)
                .fg(Color::Black)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::raw("")
    };

    let brand = Paragraph::new(Line::from(vec![
        Span::styled(
            format!(" {spinner} cloudbuild "),
            Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
        ),
        Span::styled("│ ", Style::default().fg(BORDER_DIM)),
        rbe_dot,
        Span::raw("  "),
        lan_dot,
        Span::raw("  "),
        paused_pill,
    ]))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(BORDER_DIM))
            .title(Span::styled(
                format!(" {} ", app.host_label),
                Style::default().fg(MUTED),
            )),
    );
    f.render_widget(brand, cols[0]);

    let titles = [
        " 1 Overview ",
        " 2 Metrics ",
        " 3 Fleet ",
        " 4 Transfers ",
        " 5 Logs ",
    ]
    .into_iter()
    .map(Line::from)
    .collect::<Vec<_>>();
    let tabs = Tabs::new(titles)
        .select(app.tab.index())
        .style(Style::default().fg(MUTED))
        .highlight_style(
            Style::default()
                .fg(Color::Black)
                .bg(ACCENT)
                .add_modifier(Modifier::BOLD),
        )
        .divider(Span::styled("│", Style::default().fg(BORDER_DIM)))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(BORDER_DIM))
                .title(Span::styled(" Dashboards ", Style::default().fg(MUTED))),
        );
    f.render_widget(tabs, cols[1]);
}

fn draw_telemetry_strip(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let cols = if area.width >= 110 {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([
                Constraint::Percentage(34),
                Constraint::Percentage(22),
                Constraint::Percentage(22),
                Constraint::Percentage(22),
            ])
            .split(area)
    } else {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
            .split(area)
    };

    let online = app.nodes.iter().filter(|n| n.online).count();
    let offline = app.nodes.len().saturating_sub(online);
    let lan = app.direct_peers.values().filter(|p| p.direct).count();
    let cloud_run = app
        .containers
        .iter()
        .filter(|c| c.status == "running")
        .count();

    let total_cache_ops = app.cache_hits + app.cache_stores;
    let hit_pct = (app.cache_hits * 100)
        .checked_div(total_cache_ops)
        .map(|p| format!(" ({p}%)"))
        .unwrap_or_default();

    if cols.len() == 2 {
        let active_jobs = app.active_jobs_total();
        let max_slots = app.max_slots_total().max(1);
        let left = Paragraph::new(Line::from(vec![
            Span::styled(
                format!(" {online} online"),
                Style::default().fg(GREEN).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" · {offline} off · "), Style::default().fg(MUTED)),
            Span::styled(format!("{lan} LAN"), Style::default().fg(CYAN)),
            Span::styled(
                format!(" · ☁ {cloud_run} · {active_jobs}/{max_slots} jobs"),
                Style::default().fg(if active_jobs > 0 { YELLOW } else { TEXT_SUB }),
            ),
        ]))
        .block(rounded_block(" Mesh ", false));
        f.render_widget(left, cols[0]);

        let right = Paragraph::new(Line::from(vec![
            Span::styled(
                format!(" {} hits{hit_pct}", app.cache_hits),
                Style::default().fg(GREEN),
            ),
            Span::styled(" · ", Style::default().fg(MUTED)),
            Span::styled(
                format_bytes(app.total_transferred_bytes),
                Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" xfer", Style::default().fg(MUTED)),
        ]))
        .block(rounded_block(" Cache & I/O ", false));
        f.render_widget(right, cols[1]);
        return;
    }

    let kpi1 = Paragraph::new(Line::from(vec![
        Span::styled(
            format!(" {online} online"),
            Style::default().fg(GREEN).add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!(" · {offline} off · "), Style::default().fg(MUTED)),
        Span::styled(
            format!("{lan} LAN"),
            Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(" · cloud {cloud_run}/{}", app.containers.len()),
            Style::default().fg(if cloud_run > 0 { ACCENT } else { MUTED }),
        ),
    ]))
    .block(rounded_block(" Fleet ", false));
    f.render_widget(kpi1, cols[0]);

    let active_jobs = app.active_jobs_total();
    let max_slots = app.max_slots_total().max(1);
    let ratio = (active_jobs as f64 / max_slots as f64).clamp(0.0, 1.0);
    let gauge = Gauge::default()
        .block(rounded_block(" Slots ", false))
        .gauge_style(
            Style::default()
                .fg(if active_jobs > 0 { ACCENT } else { GREEN })
                .bg(Color::Rgb(32, 32, 38)),
        )
        .ratio(ratio)
        .label(Span::styled(
            format!("{active_jobs}/{max_slots} jobs"),
            Style::default().fg(TEXT_HI).add_modifier(Modifier::BOLD),
        ));
    f.render_widget(gauge, cols[1]);

    let kpi3 = Paragraph::new(Line::from(vec![
        Span::styled(
            format!(" {} hits{hit_pct}", app.cache_hits),
            Style::default().fg(GREEN).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" · ", Style::default().fg(MUTED)),
        Span::styled(
            format_bytes(app.total_transferred_bytes),
            Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
        ),
    ]))
    .block(rounded_block(" Cache & Xfer ", false));
    f.render_widget(kpi3, cols[2]);

    let data: Vec<u64> = app.throughput_spark.iter().copied().collect();
    let peak = data.iter().copied().max().unwrap_or(0);
    let title = if peak > 0 {
        format!(" I/O ({}/s) ", format_bytes(peak * 1024))
    } else {
        " I/O 60s ".to_owned()
    };
    let spark = Sparkline::default()
        .block(rounded_block(title, false))
        .data(&data)
        .bar_set(symbols::bar::NINE_LEVELS)
        .style(Style::default().fg(CYAN));
    f.render_widget(spark, cols[3]);
}

/// Overview: 3-column Grafana vertical-stack layout (Compute & Fleet | Network & Cache | Live Activity).
fn draw_overview(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    if area.width >= 120 {
        let cols = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([
                Constraint::Percentage(34),
                Constraint::Percentage(33),
                Constraint::Percentage(33),
            ])
            .split(area);

        // Column 1: Compute & Fleet (Load + RAM % + Fleet table)
        let fleet_h = (app.total_fleet_rows() as u16 + 3).clamp(6, 12);
        let col1 = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Percentage(36),
                Constraint::Percentage(32),
                Constraint::Min(fleet_h),
            ])
            .split(cols[0]);
        draw_load_chart(f, app, col1[0]);
        draw_ram_chart(f, app, col1[1]);
        app.fleet_rect = col1[2];
        draw_nodes_table(f, app, col1[2], app.focus == FocusPane::Fleet);

        // Column 2: Network & Cache (I/O + RTT Latency + Tiered Cache Waterfall)
        let cache_h = (app.tiers.len() as u16 + 2).clamp(6, 10);
        let col2 = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Percentage(36),
                Constraint::Percentage(36),
                Constraint::Min(cache_h),
            ])
            .split(cols[1]);
        draw_throughput_chart(f, app, col2[0]);
        draw_latency_chart(f, app, col2[1]);
        draw_cache_tiers(f, app, col2[2]);

        // Column 3: Live Activity (Data Transfers + Live Stream — both latest at bottom!)
        let col3 = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
            .split(cols[2]);
        app.transfers_rect = col3[0];
        draw_transfers_panel(f, app, col3[0], app.focus == FocusPane::Transfers);
        app.events_rect = col3[1];
        draw_event_stream(f, app, col3[1], app.focus == FocusPane::Events);
        return;
    }

    // Narrow fallback: clean single vertical stack
    let fleet_height = (app.total_fleet_rows() as u16 + 3).clamp(6, 10);
    let stack = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(28),
            Constraint::Length(fleet_height),
            Constraint::Percentage(24),
            Constraint::Min(6),
        ])
        .split(area);
    draw_load_chart(f, app, stack[0]);
    app.fleet_rect = stack[1];
    draw_nodes_table(f, app, stack[1], app.focus == FocusPane::Fleet);
    app.transfers_rect = stack[2];
    draw_transfers_panel(f, app, stack[2], app.focus == FocusPane::Transfers);
    app.events_rect = stack[3];
    draw_event_stream(f, app, stack[3], app.focus == FocusPane::Events);
}

/// `[2] Metrics`: Grafana Braille graph wall (stacks 4-tall vertically on narrow terminals, 2x2 on wide).
fn draw_metrics_tab(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    if area.width < 110 {
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Percentage(25),
                Constraint::Percentage(25),
                Constraint::Percentage(25),
                Constraint::Percentage(25),
            ])
            .split(area);
        draw_load_chart(f, app, rows[0]);
        draw_ram_chart(f, app, rows[1]);
        draw_throughput_chart(f, app, rows[2]);
        draw_latency_chart(f, app, rows[3]);
        return;
    }

    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    let top = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(rows[0]);
    draw_load_chart(f, app, top[0]);
    draw_ram_chart(f, app, top[1]);

    let bot = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(rows[1]);
    draw_throughput_chart(f, app, bot[0]);
    draw_latency_chart(f, app, bot[1]);
}

/// `[3] Fleet`: Vertically stacked Fleet table + Live Node Telemetry graph + Inspector & Cache.
fn draw_fleet_tab(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    let fleet_height = (app.total_fleet_rows() as u16 + 3).clamp(7, 13);
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(fleet_height),
            Constraint::Percentage(40),
            Constraint::Min(8),
        ])
        .split(area);

    app.fleet_rect = rows[0];
    draw_nodes_table(f, app, rows[0], true);
    draw_selected_node_chart(f, app, rows[1]);

    if area.width >= 110 {
        let bot = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
            .split(rows[2]);
        draw_selected_inspector(f, app, bot[0]);
        draw_cache_tiers(f, app, bot[1]);
    } else {
        draw_selected_inspector(f, app, rows[2]);
    }
}

/// `[4] Transfers`: Vertically stacked Throughput graph + Cache Waterfall/BarChart + Transfers ledger.
fn draw_transfers_tab(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(30),
            Constraint::Length(9),
            Constraint::Min(8),
        ])
        .split(area);

    draw_throughput_chart(f, app, rows[0]);
    if area.width >= 110 {
        let mid = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(rows[1]);
        draw_cache_tiers(f, app, mid[0]);
        draw_cache_barchart(f, app, mid[1]);
    } else {
        draw_cache_tiers(f, app, rows[1]);
    }

    app.transfers_rect = rows[2];
    draw_transfers_panel(f, app, rows[2], true);
}

/// `[5] Logs`: Vertically stacked Live SSE Event Stream + Recent Jobs.
fn draw_logs_tab(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(70), Constraint::Percentage(30)])
        .split(area);
    app.events_rect = rows[0];
    draw_event_stream(f, app, rows[0], true);
    draw_jobs_panel(f, app, rows[1]);
}

// ============================================================================
// Grafana Braille Time-Series Charts
// ============================================================================

struct PlotSeries {
    label: String,
    color: Color,
    pts: Vec<(f64, f64)>,
}

fn chart_block_with_legend(title: impl Into<String>, legend: &[(String, Color)]) -> Block<'static> {
    let mut b = rounded_block(title, false);
    if !legend.is_empty() {
        let mut spans: Vec<Span<'static>> = vec![Span::raw(" ")];
        for (i, (lbl, color)) in legend.iter().enumerate() {
            if i > 0 {
                spans.push(Span::styled("  ", Style::default().fg(MUTED)));
            }
            spans.push(Span::styled("● ", Style::default().fg(*color)));
            spans.push(Span::styled(lbl.clone(), Style::default().fg(TEXT_SUB)));
        }
        spans.push(Span::raw(" "));
        b = b.title_bottom(Line::from(spans));
    }
    b
}

fn draw_load_chart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let series_owned: Vec<PlotSeries> = app
        .node_load_series
        .iter()
        .enumerate()
        .map(|(i, (name, s))| PlotSeries {
            label: format!("{name} {:.1}", s.last()),
            color: SERIES_COLORS[i % SERIES_COLORS.len()],
            pts: s.as_xy(),
        })
        .collect();
    let legend: Vec<(String, Color)> = series_owned
        .iter()
        .map(|s| (s.label.clone(), s.color))
        .collect();

    let max_y = app
        .node_load_series
        .values()
        .map(RingSeries::max)
        .fold(4.0_f64, f64::max)
        .ceil()
        .max(4.0);

    let datasets: Vec<Dataset> = series_owned
        .iter()
        .map(|s| {
            Dataset::default()
                .marker(symbols::Marker::Braille)
                .graph_type(GraphType::Line)
                .style(Style::default().fg(s.color))
                .data(&s.pts)
        })
        .collect();

    let chart = Chart::new(datasets)
        .block(chart_block_with_legend(" Cluster Load (1m) ", &legend))
        .x_axis(time_x_axis())
        .y_axis(
            Axis::default()
                .style(Style::default().fg(MUTED))
                .bounds([0.0, max_y])
                .labels([
                    Line::from("0"),
                    Line::from(format!("{:.0}", max_y / 2.0)),
                    Line::from(format!("{max_y:.0}")),
                ]),
        )
        .legend_position(None);
    f.render_widget(chart, area);
}

fn draw_ram_chart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let series_owned: Vec<PlotSeries> = app
        .node_ram_pct_series
        .iter()
        .enumerate()
        .map(|(i, (name, s))| PlotSeries {
            label: format!("{name} {:.0}%", s.last()),
            color: SERIES_COLORS[i % SERIES_COLORS.len()],
            pts: s.as_xy(),
        })
        .collect();
    let legend: Vec<(String, Color)> = series_owned
        .iter()
        .map(|s| (s.label.clone(), s.color))
        .collect();

    let datasets: Vec<Dataset> = series_owned
        .iter()
        .map(|s| {
            Dataset::default()
                .marker(symbols::Marker::Braille)
                .graph_type(GraphType::Line)
                .style(Style::default().fg(s.color))
                .data(&s.pts)
        })
        .collect();

    let chart = Chart::new(datasets)
        .block(chart_block_with_legend(" Memory Utilization (%) ", &legend))
        .x_axis(time_x_axis())
        .y_axis(
            Axis::default()
                .style(Style::default().fg(MUTED))
                .bounds([0.0, 100.0])
                .labels([Line::from("0%"), Line::from("50%"), Line::from("100%")]),
        )
        .legend_position(None);
    f.render_widget(chart, area);
}

fn draw_throughput_chart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let up_pts = app.up_kib_series.as_xy();
    let down_pts = app.down_kib_series.as_xy();
    let cache_pts = app.cache_kib_series.as_xy();

    let max_y = app
        .up_kib_series
        .max()
        .max(app.down_kib_series.max())
        .max(app.cache_kib_series.max())
        .max(64.0)
        * 1.15;

    let legend = vec![
        (
            format!(
                "↑ {}",
                format_bytes((app.up_kib_series.last() * 1024.0) as u64)
            ),
            CYAN,
        ),
        (
            format!(
                "↓ {}",
                format_bytes((app.down_kib_series.last() * 1024.0) as u64)
            ),
            MAGENTA,
        ),
        (
            format!(
                "cache {}",
                format_bytes((app.cache_kib_series.last() * 1024.0) as u64)
            ),
            GREEN,
        ),
    ];

    let datasets = vec![
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(CYAN))
            .data(&up_pts),
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(MAGENTA))
            .data(&down_pts),
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(GREEN))
            .data(&cache_pts),
    ];

    let chart = Chart::new(datasets)
        .block(chart_block_with_legend(" Network & Cache I/O ", &legend))
        .x_axis(time_x_axis())
        .y_axis(
            Axis::default()
                .style(Style::default().fg(MUTED))
                .bounds([0.0, max_y])
                .labels([
                    Line::from("0"),
                    Line::from(format_bytes(((max_y / 2.0) * 1024.0) as u64)),
                    Line::from(format_bytes((max_y * 1024.0) as u64)),
                ]),
        )
        .legend_position(None);
    f.render_widget(chart, area);
}

fn draw_latency_chart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let mut series_owned: Vec<PlotSeries> = app
        .peer_rtt_series
        .iter()
        .enumerate()
        .map(|(i, (name, s))| PlotSeries {
            label: format!("{name} {:.0}ms", s.last()),
            color: SERIES_COLORS[i % SERIES_COLORS.len()],
            pts: s.as_xy(),
        })
        .collect();

    if !app.hub_rtt_series.points.is_empty() {
        series_owned.push(PlotSeries {
            label: format!("hub {:.0}ms", app.hub_rtt_series.last()),
            color: YELLOW,
            pts: app.hub_rtt_series.as_xy(),
        });
    }
    let legend: Vec<(String, Color)> = series_owned
        .iter()
        .map(|s| (s.label.clone(), s.color))
        .collect();

    let max_y = app
        .peer_rtt_series
        .values()
        .map(RingSeries::max)
        .fold(app.hub_rtt_series.max(), f64::max)
        .max(50.0)
        * 1.15;

    let datasets: Vec<Dataset> = series_owned
        .iter()
        .map(|s| {
            Dataset::default()
                .marker(symbols::Marker::Braille)
                .graph_type(GraphType::Line)
                .style(Style::default().fg(s.color))
                .data(&s.pts)
        })
        .collect();

    let chart = Chart::new(datasets)
        .block(chart_block_with_legend(" Mesh RTT Latency (ms) ", &legend))
        .x_axis(time_x_axis())
        .y_axis(
            Axis::default()
                .style(Style::default().fg(MUTED))
                .bounds([0.0, max_y])
                .labels([
                    Line::from("0ms"),
                    Line::from(format!("{:.0}ms", max_y / 2.0)),
                    Line::from(format!("{max_y:.0}ms")),
                ]),
        )
        .legend_position(None);
    f.render_widget(chart, area);
}

fn draw_selected_node_chart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let node_id = app
        .table_state
        .selected()
        .and_then(|i| app.nodes.get(i))
        .map(|n| n.node_id.as_str().to_owned());

    let Some(id) = node_id else {
        let p = Paragraph::new(Line::from(Span::styled(
            "Select an online node to view live telemetry curves.",
            Style::default().fg(MUTED),
        )))
        .block(rounded_block(" Node Telemetry ", false));
        f.render_widget(p, area);
        return;
    };

    let load_pts = app
        .node_load_series
        .get(&id)
        .map(RingSeries::as_xy)
        .unwrap_or_default();
    let ram_pts = app
        .node_ram_pct_series
        .get(&id)
        .map(RingSeries::as_xy)
        .unwrap_or_default();
    let max_load = app
        .node_load_series
        .get(&id)
        .map(RingSeries::max)
        .unwrap_or(0.0);
    let max_y = max_load.max(100.0);

    let load_lbl = format!(
        "Load {:.1}",
        app.node_load_series
            .get(&id)
            .map(RingSeries::last)
            .unwrap_or(0.0)
    );
    let ram_lbl = format!(
        "RAM {:.0}%",
        app.node_ram_pct_series
            .get(&id)
            .map(RingSeries::last)
            .unwrap_or(0.0)
    );

    let legend = vec![(load_lbl, ACCENT), (ram_lbl, CYAN)];

    let datasets = vec![
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(ACCENT))
            .data(&load_pts),
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(CYAN))
            .data(&ram_pts),
    ];

    let chart = Chart::new(datasets)
        .block(chart_block_with_legend(
            format!(" Live Telemetry · {id} "),
            &legend,
        ))
        .x_axis(time_x_axis())
        .y_axis(
            Axis::default()
                .style(Style::default().fg(MUTED))
                .bounds([0.0, max_y])
                .labels([
                    Line::from("0"),
                    Line::from(format!("{:.0}", max_y / 2.0)),
                    Line::from(format!("{max_y:.0}")),
                ]),
        )
        .legend_position(None);
    f.render_widget(chart, area);
}

fn draw_cache_barchart(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let bars: Vec<Bar> = app
        .tiers
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let val = match t.latency_ms {
                Some(0) => 1,
                Some(ms) => ms,
                None => 0,
            };
            let color = if !t.reachable {
                MUTED
            } else if i == 0 {
                GREEN
            } else if val < 50 {
                CYAN
            } else {
                YELLOW
            };
            let lbl = format!("L{} {}", i + 1, t.name.trim_start_matches("peer:"));
            Bar::default()
                .value(val)
                .label(Line::from(lbl))
                .text_value(if t.reachable {
                    if val <= 1 {
                        "local".to_owned()
                    } else {
                        format!("{val}ms")
                    }
                } else {
                    "off".to_owned()
                })
                .style(Style::default().fg(color))
        })
        .collect();

    let chart = BarChart::default()
        .block(rounded_block(" Cache Tier Latency (ms) ", false))
        .data(BarGroup::default().bars(&bars))
        .bar_width(11)
        .bar_gap(2)
        .value_style(Style::default().fg(TEXT_HI).add_modifier(Modifier::BOLD))
        .label_style(Style::default().fg(TEXT_SUB));
    f.render_widget(chart, area);
}

fn time_x_axis() -> Axis<'static> {
    Axis::default()
        .style(Style::default().fg(MUTED))
        .bounds([0.0, (SERIES_WINDOW.saturating_sub(1)) as f64])
        .labels([Line::from("-60s"), Line::from("-30s"), Line::from("now")])
}

// ============================================================================
// Tables, Panels & Modals
// ============================================================================

fn draw_nodes_table(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect, focused: bool) {
    let compact = area.width < 88;
    let header_cells: Vec<Cell> = if compact {
        ["NODE", "STATUS", "LATENCY", "SLOTS", "RAM", "LOAD"]
            .into_iter()
            .map(|h| Cell::from(h).style(Style::default().fg(MUTED).add_modifier(Modifier::BOLD)))
            .collect()
    } else {
        [
            "NODE",
            "STATUS",
            "LATENCY",
            "PLATFORM",
            "SLOTS",
            "RAM",
            "LOAD",
            "ROLES / TAGS",
        ]
        .into_iter()
        .map(|h| Cell::from(h).style(Style::default().fg(MUTED).add_modifier(Modifier::BOLD)))
        .collect()
    };
    let header = Row::new(header_cells).height(1);

    let mut rows: Vec<Row> = app
        .nodes
        .iter()
        .map(|n| {
            let (status_text, status_style) = if n.online {
                ("● online", Style::default().fg(GREEN))
            } else {
                ("○ offline", Style::default().fg(MUTED))
            };
            let (lat_text, lat_style) = if !n.online {
                ("-".to_owned(), Style::default().fg(MUTED))
            } else if app
                .self_node_id
                .as_deref()
                .is_some_and(|me| me.eq_ignore_ascii_case(n.node_id.as_str()))
            {
                ("local".to_owned(), Style::default().fg(MUTED))
            } else if let Some(p) = app.direct_peers.get(n.node_id.as_str())
                && p.direct
            {
                (
                    format!("{}ms lan", p.latency_ms),
                    Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
                )
            } else if let Some(ms) = app.upstream_rtt_ms {
                (format!("{ms}ms hub"), Style::default().fg(MUTED))
            } else {
                ("hub".to_owned(), Style::default().fg(MUTED))
            };

            let (slots, slots_style) = if !n.online {
                ("-".to_owned(), Style::default().fg(MUTED))
            } else {
                let active = n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
                let max_c = n.capabilities.max_concurrency.max(1);
                let text = if compact {
                    format!("{active}/{max_c}")
                } else {
                    let filled = (active as usize).min(max_c as usize);
                    let empty = (max_c as usize).saturating_sub(filled);
                    format!(
                        "{}{} {active}/{max_c}",
                        "█".repeat(filled),
                        "░".repeat(empty)
                    )
                };
                let style = if active > 0 {
                    Style::default().fg(YELLOW).add_modifier(Modifier::BOLD)
                } else {
                    Style::default().fg(MUTED)
                };
                (text, style)
            };

            let ram = match &n.telemetry {
                Some(t) if n.online && n.capabilities.total_memory_mb > 0 => format!(
                    "{:.0}/{:.0}G",
                    t.free_memory_mb as f64 / 1024.0,
                    n.capabilities.total_memory_mb as f64 / 1024.0
                ),
                _ if n.capabilities.total_memory_mb > 0 => {
                    format!("-/{:.0}G", n.capabilities.total_memory_mb as f64 / 1024.0)
                }
                _ => "-".to_owned(),
            };

            let (load, load_style) = match &n.telemetry {
                Some(t) if n.online => {
                    let c = if t.load_avg_1m > (n.capabilities.cpu_cores as f32 * 2.0) {
                        RED
                    } else if t.load_avg_1m > n.capabilities.cpu_cores as f32 {
                        YELLOW
                    } else {
                        GREEN
                    };
                    (format!("{:.1}", t.load_avg_1m), Style::default().fg(c))
                }
                _ => ("-".to_owned(), Style::default().fg(MUTED)),
            };

            let name_style = if n.online {
                Style::default().fg(TEXT_HI).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(MUTED)
            };

            if compact {
                Row::new(vec![
                    Cell::from(n.node_id.as_str()).style(name_style),
                    Cell::from(status_text).style(status_style),
                    Cell::from(lat_text).style(lat_style),
                    Cell::from(slots).style(slots_style),
                    Cell::from(ram).style(Style::default().fg(TEXT_SUB)),
                    Cell::from(load).style(load_style),
                ])
            } else {
                let mut roles = Vec::new();
                if n.capabilities.storage.is_some() {
                    roles.push("storage".to_owned());
                }
                if n.capabilities.relay.is_some() {
                    roles.push("relay".to_owned());
                }
                for t in n.capabilities.tags.iter().take(3) {
                    if !roles.iter().any(|r| r == t.as_str()) {
                        roles.push(t.as_str().to_owned());
                    }
                }
                let roles_str = if roles.is_empty() {
                    "-".to_owned()
                } else {
                    roles.join(", ")
                };

                Row::new(vec![
                    Cell::from(n.node_id.as_str()).style(name_style),
                    Cell::from(status_text).style(status_style),
                    Cell::from(lat_text).style(lat_style),
                    Cell::from(format!("{}/{}", n.capabilities.os, n.capabilities.arch))
                        .style(Style::default().fg(TEXT_SUB)),
                    Cell::from(slots).style(slots_style),
                    Cell::from(ram).style(Style::default().fg(TEXT_SUB)),
                    Cell::from(load).style(load_style),
                    Cell::from(roles_str).style(Style::default().fg(MUTED)),
                ])
            }
        })
        .collect();

    for c in &app.containers {
        let is_running = c.status == "running";
        let (st_text, st_style) = if is_running {
            (
                "● running",
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            )
        } else {
            ("◐ warm", Style::default().fg(CYAN))
        };
        let lat = match app.upstream_rtt_ms {
            Some(ms) => format!("{ms}ms cf"),
            None => "cloud".to_owned(),
        };
        let slots = if is_running {
            format!("{}/1", c.active_sessions)
        } else {
            "0/1".to_owned()
        };
        let slot_style = if is_running {
            Style::default().fg(YELLOW)
        } else {
            Style::default().fg(MUTED)
        };
        if compact {
            rows.push(Row::new(vec![
                Cell::from(format!("cf:{}", c.workspace_id))
                    .style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                Cell::from(st_text).style(st_style),
                Cell::from(lat).style(Style::default().fg(MUTED)),
                Cell::from(slots).style(slot_style),
                Cell::from("cf").style(Style::default().fg(MUTED)),
                Cell::from("-").style(Style::default().fg(MUTED)),
            ]));
        } else {
            rows.push(Row::new(vec![
                Cell::from(format!("cf:{}", c.workspace_id))
                    .style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                Cell::from(st_text).style(st_style),
                Cell::from(lat).style(Style::default().fg(MUTED)),
                Cell::from("linux/x86_64").style(Style::default().fg(TEXT_SUB)),
                Cell::from(slots).style(slot_style),
                Cell::from("cf").style(Style::default().fg(MUTED)),
                Cell::from("-").style(Style::default().fg(MUTED)),
                Cell::from(format!("cloudflare-container ({} jobs)", c.total_jobs))
                    .style(Style::default().fg(MUTED)),
            ]));
        }
    }

    let title = if app.containers.is_empty() {
        format!(" Mesh Fleet ({}) ", app.nodes.len())
    } else {
        format!(
            " Mesh Fleet ({} nodes · {} cloud) ",
            app.nodes.len(),
            app.containers.len()
        )
    };

    let widths: Vec<Constraint> = if compact {
        vec![
            Constraint::Length(12),
            Constraint::Length(9),
            Constraint::Length(9),
            Constraint::Length(5),
            Constraint::Length(8),
            Constraint::Min(5),
        ]
    } else {
        vec![
            Constraint::Length(13),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(9),
            Constraint::Length(8),
            Constraint::Length(6),
            Constraint::Min(12),
        ]
    };

    let table = Table::new(rows, widths)
        .header(header)
        .block(rounded_block(title, focused))
        .row_highlight_style(Style::default().bg(ROW_HI_BG).add_modifier(Modifier::BOLD))
        .highlight_symbol("▸ ");

    f.render_stateful_widget(table, area, &mut app.table_state);
}

fn draw_selected_inspector(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let sel = app.table_state.selected();
    let (title, lines) = match sel {
        Some(idx) if idx < app.nodes.len() => {
            let n = &app.nodes[idx];
            let mut out = vec![Line::from(vec![
                Span::styled("Host:  ", Style::default().fg(MUTED)),
                Span::styled(
                    format!(
                        "{} ({}c · {} jobs)",
                        n.capabilities.hostname, n.capabilities.cpu_cores, n.total_jobs
                    ),
                    Style::default().fg(TEXT_HI),
                ),
            ])];
            if let Some(p) = app.direct_peers.get(n.node_id.as_str())
                && p.direct
            {
                out.push(Line::from(vec![
                    Span::styled("LAN:   ", Style::default().fg(MUTED)),
                    Span::styled(
                        format!(
                            "{} ({}ms · direct P2P + bulk LZ4)",
                            p.base_url, p.latency_ms
                        ),
                        Style::default().fg(CYAN),
                    ),
                ]));
            }
            if !n.capabilities.gpus.is_empty() {
                let gpu_str = n
                    .capabilities
                    .gpus
                    .iter()
                    .map(|g| match g.vram_mb {
                        Some(v) => format!("{} ({}G)", g.model, v / 1024),
                        None => g.model.clone(),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push(Line::from(vec![
                    Span::styled("GPU:   ", Style::default().fg(MUTED)),
                    Span::styled(gpu_str, Style::default().fg(MAGENTA)),
                ]));
            }
            if let Some(sc) = &n.capabilities.storage {
                out.push(Line::from(vec![
                    Span::styled("CAS:   ", Style::default().fg(MUTED)),
                    Span::styled(
                        format!(
                            "{:.2}/{:.0}G @ {}",
                            sc.used_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                            sc.max_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                            sc.url
                        ),
                        Style::default().fg(GREEN),
                    ),
                ]));
            }
            if let Some(t) = &n.telemetry
                && !t.warm_workspaces.is_empty()
            {
                out.push(Line::from(vec![
                    Span::styled("Warm:  ", Style::default().fg(MUTED)),
                    Span::styled(
                        format!(
                            "{} ({})",
                            t.warm_workspaces.len(),
                            t.warm_workspaces
                                .iter()
                                .take(4)
                                .map(|w| w.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                        Style::default().fg(TEXT_SUB),
                    ),
                ]));
            }
            if !n.capabilities.toolchains.is_empty() {
                out.push(Line::from(vec![
                    Span::styled("Tools: ", Style::default().fg(MUTED)),
                    Span::styled(
                        n.capabilities.toolchains.join(", "),
                        Style::default().fg(TEXT_SUB),
                    ),
                ]));
            }
            if !n.capabilities.tags.is_empty() {
                let tags = n
                    .capabilities
                    .tags
                    .iter()
                    .map(|t| t.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push(Line::from(vec![
                    Span::styled("Tags:  ", Style::default().fg(MUTED)),
                    Span::styled(tags, Style::default().fg(YELLOW)),
                ]));
            }
            (format!(" Inspector · {} ", n.node_id), out)
        }
        Some(idx) if idx - app.nodes.len() < app.containers.len() => {
            let c = &app.containers[idx - app.nodes.len()];
            let out = vec![
                Line::from(vec![
                    Span::styled("Runtime:   ", Style::default().fg(MUTED)),
                    Span::styled(
                        "Cloudflare Container (BuildBox DO)",
                        Style::default().fg(ACCENT),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Workspace: ", Style::default().fg(MUTED)),
                    Span::styled(c.workspace_id.clone(), Style::default().fg(TEXT_HI)),
                ]),
                Line::from(vec![
                    Span::styled("Status:    ", Style::default().fg(MUTED)),
                    Span::styled(
                        format!(
                            "{} ({} active · {} jobs)",
                            c.status, c.active_sessions, c.total_jobs
                        ),
                        Style::default().fg(GREEN),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Started:   ", Style::default().fg(MUTED)),
                    Span::styled(c.started_at.clone(), Style::default().fg(TEXT_SUB)),
                ]),
            ];
            (format!(" Inspector · ☁ {} ", c.workspace_id), out)
        }
        _ => (
            " Inspector ".to_owned(),
            vec![Line::from(Span::styled(
                "Select a node with ↑/↓ or click to inspect.",
                Style::default().fg(MUTED),
            ))],
        ),
    };

    let p = Paragraph::new(lines)
        .wrap(Wrap { trim: true })
        .block(rounded_block(title, false));
    f.render_widget(p, area);
}

fn draw_cache_tiers(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let lines: Vec<Line> = if app.tiers.is_empty() {
        vec![Line::from(Span::styled(
            "Probing cache tiers...",
            Style::default().fg(MUTED),
        ))]
    } else {
        app.tiers
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let (dot, style) = if t.reachable {
                    match t.latency_ms {
                        Some(0) => ("● local".to_owned(), Style::default().fg(GREEN)),
                        Some(ms) => (format!("● {ms:>3}ms"), Style::default().fg(CYAN)),
                        None => ("● ok".to_owned(), Style::default().fg(GREEN)),
                    }
                } else {
                    ("○ off".to_owned(), Style::default().fg(MUTED))
                };
                let bar_and_usage = match (t.used_bytes, t.max_bytes) {
                    (Some(u), Some(m)) if m > 0 => {
                        let pct = ((u as f64 / m as f64) * 6.0).round().clamp(0.0, 6.0) as usize;
                        format!(
                            " {}{} {:.1}/{:.0}G",
                            "▰".repeat(pct),
                            "▱".repeat(6 - pct),
                            u as f64 / (1024.0 * 1024.0 * 1024.0),
                            m as f64 / (1024.0 * 1024.0 * 1024.0)
                        )
                    }
                    _ => String::new(),
                };
                Line::from(vec![
                    Span::styled(
                        format!("L{} ", i + 1),
                        Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(format!("{:<15} ", t.name), Style::default().fg(TEXT_HI)),
                    Span::styled(dot, style),
                    Span::styled(bar_and_usage, Style::default().fg(MUTED)),
                ])
            })
            .collect()
    };

    let p = Paragraph::new(lines).block(rounded_block(" Tiered Cache Waterfall ", false));
    f.render_widget(p, area);
}

fn draw_transfers_panel(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect, focused: bool) {
    let max_lines = area.height.saturating_sub(2).max(1) as usize;
    let active_count = app
        .transfers
        .iter()
        .filter(|t| t.status == "active")
        .count();
    let lines: Vec<Line> = if app.transfers.is_empty() {
        vec![Line::from(Span::styled(
            "No transfers yet — syncs, artifacts & cache hits stream here.",
            Style::default().fg(MUTED),
        ))]
    } else {
        // Tail-ordered: oldest at top -> latest at bottom!
        let mut window: Vec<&TransferRecord> = app
            .transfers
            .iter()
            .skip(app.transfer_scroll)
            .take(max_lines)
            .collect();
        window.reverse();
        window
            .into_iter()
            .map(|tr| {
                let (icon, icon_color) = match tr.status.as_str() {
                    "active" => ("▶", YELLOW),
                    "done" => ("✓", GREEN),
                    _ => ("✗", RED),
                };
                let bar = if tr.status == "active"
                    && let Some(tot) = tr.total_bytes
                    && tot > 0
                {
                    let pct = ((tr.bytes as f64 / tot as f64) * 5.0)
                        .round()
                        .clamp(0.0, 5.0) as usize;
                    format!("{}{} ", "█".repeat(pct), "░".repeat(5 - pct))
                } else {
                    String::new()
                };
                let size_str = match tr.total_bytes {
                    Some(tot) if tr.status == "active" && tot > 0 => {
                        format!("{}/{}", format_bytes(tr.bytes), format_bytes(tot))
                    }
                    _ => format_bytes(tr.bytes),
                };
                let rate_str = if tr.duration_ms >= 5 && tr.bytes > 0 {
                    let bps = (tr.bytes as f64) / (tr.duration_ms as f64 / 1000.0);
                    format!(" {}/s", format_bytes(bps as u64))
                } else {
                    String::new()
                };
                let (badge, route_color) = match tr.kind.as_str() {
                    "sync-r2" => ("R2LZ4", CYAN),
                    "sync-lz4" => ("LZ4  ", CYAN),
                    "artifact-lz4" => ("ART  ", MAGENTA),
                    "rsync-ssh" => ("RSYNC", ACCENT),
                    "sync" => ("SYNC ", CYAN),
                    "artifact" => ("ART  ", MAGENTA),
                    "cache" => ("CACHE", GREEN),
                    _ => ("XFER ", TEXT_SUB),
                };
                Line::from(vec![
                    Span::styled(format!("{icon} "), Style::default().fg(icon_color)),
                    Span::styled(
                        format!("[{badge}] "),
                        Style::default()
                            .fg(route_color)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("{} ──▶ {} ", tr.from, tr.to),
                        Style::default().fg(TEXT_HI).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(bar, Style::default().fg(YELLOW)),
                    Span::styled(
                        format!("{size_str}{rate_str} "),
                        Style::default().fg(TEXT_SUB),
                    ),
                    Span::styled(tr.label.clone(), Style::default().fg(MUTED)),
                ])
            })
            .collect()
    };

    let scroll_hint = if app.transfer_scroll > 0 {
        format!(" ↑{} ", app.transfer_scroll)
    } else {
        String::new()
    };
    let title = if active_count > 0 {
        format!(" Data Transfers · {active_count} active{scroll_hint} ")
    } else {
        format!(" Data Transfers ({}){scroll_hint} ", app.transfers.len())
    };

    let p = Paragraph::new(lines).block(rounded_block(title, focused));
    f.render_widget(p, area);
}

fn draw_event_stream(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect, focused: bool) {
    let filter = app.active_filter();
    let max_lines = area.height.saturating_sub(2).max(1) as usize;
    let filtered: Vec<&MeshEvent> = app
        .events
        .iter()
        .filter(|e| filter == "all" || e.kind == filter)
        .collect();

    let lines: Vec<Line> = if filtered.is_empty() {
        vec![Line::from(Span::styled(
            format!("No `{filter}` events yet."),
            Style::default().fg(MUTED),
        ))]
    } else {
        // Tail-ordered: oldest at top -> latest at bottom!
        let mut window: Vec<&MeshEvent> = filtered
            .into_iter()
            .skip(app.event_scroll)
            .take(max_lines)
            .collect();
        window.reverse();
        window
            .into_iter()
            .map(|ev| {
                let ts = format_hms(ev.ts_epoch_ms);
                let (tag, color) = match ev.kind.as_str() {
                    "cache" => ("CACHE", GREEN),
                    "route" => ("ROUTE", CYAN),
                    "job" => ("JOB  ", YELLOW),
                    "node" => ("NODE ", MAGENTA),
                    "rbe" => ("RBE  ", ACCENT),
                    _ => ("SYS  ", MUTED),
                };
                let msg_color = match ev.level.as_str() {
                    "ok" => TEXT_HI,
                    "warn" => YELLOW,
                    "err" => RED,
                    _ => TEXT_SUB,
                };
                Line::from(vec![
                    Span::styled(format!("{ts} "), Style::default().fg(MUTED)),
                    Span::styled(
                        format!("[{tag}] "),
                        Style::default().fg(color).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(format!("{:<10} ", ev.source), Style::default().fg(TEXT_HI)),
                    Span::styled(ev.message.clone(), Style::default().fg(msg_color)),
                ])
            })
            .collect()
    };

    let scroll_hint = if app.event_scroll > 0 {
        format!(" ↑{} ", app.event_scroll)
    } else {
        String::new()
    };
    let title = format!(" Live Stream · filter:{filter}{scroll_hint} ");
    let p = Paragraph::new(lines).block(rounded_block(title, focused));
    f.render_widget(p, area);
}

fn draw_jobs_panel(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let max_lines = area.height.saturating_sub(2).max(1) as usize;
    let lines: Vec<Line> = if app.jobs.is_empty() {
        vec![Line::from(Span::styled(
            "No recent hub jobs yet.",
            Style::default().fg(MUTED),
        ))]
    } else {
        app.jobs
            .iter()
            .take(max_lines)
            .map(|j| {
                let (icon, color) = match j.status.as_str() {
                    "working" | "running" | "queued" => ("●", YELLOW),
                    "completed" => ("✓", GREEN),
                    "failed" | "cancelled" => ("✗", RED),
                    _ => ("·", MUTED),
                };
                let cmd = if j.command.is_empty() {
                    j.id.chars().take(12).collect::<String>()
                } else {
                    j.command.join(" ")
                };
                let node = j
                    .routed_to
                    .as_deref()
                    .unwrap_or("-")
                    .trim_start_matches("node:");
                let dur = j
                    .duration_ms
                    .map(|ms| format!(" {:.1}s", ms as f64 / 1000.0))
                    .unwrap_or_default();
                Line::from(vec![
                    Span::styled(format!("{icon} "), Style::default().fg(color)),
                    Span::styled(format!("{node:<10} "), Style::default().fg(CYAN)),
                    Span::styled(cmd, Style::default().fg(TEXT_HI)),
                    Span::styled(dur, Style::default().fg(MUTED)),
                ])
            })
            .collect()
    };

    let p = Paragraph::new(lines).block(rounded_block(
        format!(" Recent Jobs ({}) ", app.jobs.len()),
        false,
    ));
    f.render_widget(p, area);
}

fn draw_footer(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let rtt = app
        .upstream_rtt_ms
        .map(|ms| format!("hub {ms}ms"))
        .unwrap_or_else(|| "hub --".to_owned());
    let key =
        |k: &'static str| Span::styled(k, Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));
    let dim = |s: &str| Span::styled(s.to_owned(), Style::default().fg(MUTED));

    let line = Line::from(vec![
        Span::raw(" "),
        key("1-5"),
        dim(" dashboards  "),
        key("Tab"),
        dim(" focus  "),
        key("↑/↓"),
        dim(" nav  "),
        key("p"),
        dim(" probe  "),
        key("f"),
        dim(&format!(" filter({})  ", app.active_filter())),
        key("Space"),
        dim(" pause  "),
        key("r"),
        dim(" refresh  "),
        key("?"),
        dim(" help  "),
        key("q"),
        dim(" quit  "),
        Span::styled(format!("│ {rtt} · 4Hz"), Style::default().fg(MUTED)),
    ]);
    f.render_widget(Paragraph::new(line), area);
}

fn draw_help_modal(f: &mut ratatui::Frame<'_>, area: Rect) {
    let modal = centered_rect(66, 18, area);
    f.render_widget(Clear, modal);
    let rows = vec![
        (
            "1 / 2 / 3 / 4 / 5",
            "Overview, Metrics (2x2 Graphs), Fleet, Transfers, Logs",
        ),
        (
            "Tab / Shift+Tab",
            "Move focus between Fleet, Live Stream & Transfers",
        ),
        (
            "↑/↓ or j/k",
            "Select row or scroll focused pane (Mouse wheel works!)",
        ),
        ("PgUp / PgDn / g / G", "Fast scroll / jump to top or bottom"),
        ("p", "Probe selected node's direct LAN latency right now"),
        (
            "f",
            "Cycle event stream filter (all/cache/route/job/node/system)",
        ),
        ("Space", "Pause / resume auto-scrolling"),
        ("r", "Force immediate live refresh from MeshHub"),
        ("c", "Clear local stream & transfer buffers"),
        ("? / Esc / q", "Toggle help / close modal / quit"),
    ];
    let lines: Vec<Line> = rows
        .into_iter()
        .map(|(k, desc)| {
            Line::from(vec![
                Span::styled(
                    format!("  {k:<21}"),
                    Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
                ),
                Span::styled(desc, Style::default().fg(TEXT_HI)),
            ])
        })
        .collect();
    let p = Paragraph::new(lines).alignment(Alignment::Left).block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(ACCENT))
            .style(Style::default().bg(Color::Rgb(24, 24, 28)))
            .title(Span::styled(
                " cloudbuild dash · Keybindings ",
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, modal);
}

fn rounded_block(title: impl Into<String>, focused: bool) -> Block<'static> {
    let border_color = if focused { ACCENT } else { BORDER_DIM };
    let title_color = if focused { ACCENT } else { TEXT_HI };
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(border_color))
        .title(Span::styled(
            title.into(),
            Style::default()
                .fg(title_color)
                .add_modifier(Modifier::BOLD),
        ))
}

fn centered_rect(width: u16, height: u16, area: Rect) -> Rect {
    let w = width.min(area.width.saturating_sub(2));
    let h = height.min(area.height.saturating_sub(2));
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + (area.height.saturating_sub(h)) / 2;
    Rect::new(x, y, w, h)
}

fn point_in(r: Rect, col: u16, row: u16) -> bool {
    r.width > 0
        && r.height > 0
        && col >= r.x
        && col < r.x.saturating_add(r.width)
        && row >= r.y
        && row < r.y.saturating_add(r.height)
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn format_hms(epoch_ms: u64) -> String {
    let secs = (epoch_ms / 1000) % 86_400;
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}
