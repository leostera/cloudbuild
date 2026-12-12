//! `cloudbuild dash` — Real-time streaming Build Mesh TUI (ratatui + crossterm)
//! and `--json` live NDJSON event + transfer stream.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IsTerminal};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use cloudbuild_protocol::{CloudContainerSummary, NodeSummary};
use crossterm::event::{self, Event as CEvent, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use http::{Method, Request};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState, Wrap};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::client::fetch_mesh_nodes;
use crate::config::{Config, DEFAULT_RBE_LISTEN, HostConfig};
use crate::local_mesh::{
    DEFAULT_LOCAL_CONTROL_LISTEN, DirectPeerProbe, JobSummary, LiveStreamItem, MeshEvent,
    TransferRecord, fetch_recent_jobs, try_local_cache, try_local_events, try_local_jobs,
    try_local_nodes, try_local_transfers,
};
use crate::relay::{ResolvedCacheTierInfo, build_tiered_cas};

const MAX_DISPLAY_EVENTS: usize = 300;
const MAX_DISPLAY_TRANSFERS: usize = 120;
const POLL_INTERVAL: Duration = Duration::from_millis(250);
const SPINNER_FRAMES: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const EVENT_FILTERS: &[&str] = &["all", "cache", "route", "job", "node", "system"];

enum DashMsg {
    Snapshot {
        nodes: Vec<NodeSummary>,
        containers: Vec<CloudContainerSummary>,
        direct_peers: BTreeMap<String, DirectPeerProbe>,
        tiers: Vec<ResolvedCacheTierInfo>,
        jobs: Vec<JobSummary>,
        transfers: Vec<TransferRecord>,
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
    nodes: Vec<NodeSummary>,
    containers: Vec<CloudContainerSummary>,
    direct_peers: BTreeMap<String, DirectPeerProbe>,
    tiers: Vec<ResolvedCacheTierInfo>,
    jobs: Vec<JobSummary>,
    events: VecDeque<MeshEvent>,
    transfers: VecDeque<TransferRecord>,
    table_state: TableState,
    filter_idx: usize,
    tick: usize,
    rbe_up: bool,
    control_up: bool,
    upstream_rtt_ms: Option<u64>,
    cache_hits: u64,
    cache_stores: u64,
    lan_routes: u64,
    total_transferred_bytes: u64,
}

impl DashApp {
    fn new(host_label: String, self_node_id: Option<String>) -> Self {
        let mut table_state = TableState::default();
        table_state.select(Some(0));
        Self {
            host_label,
            self_node_id,
            nodes: Vec::new(),
            containers: Vec::new(),
            direct_peers: BTreeMap::new(),
            tiers: Vec::new(),
            jobs: Vec::new(),
            events: VecDeque::new(),
            transfers: VecDeque::new(),
            table_state,
            filter_idx: 0,
            tick: 0,
            rbe_up: false,
            control_up: false,
            upstream_rtt_ms: None,
            cache_hits: 0,
            cache_stores: 0,
            lan_routes: 0,
            total_transferred_bytes: 0,
        }
    }

    fn total_fleet_rows(&self) -> usize {
        self.nodes.len() + self.containers.len()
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
    }

    fn upsert_transfer(&mut self, tr: TransferRecord) {
        if let Some(pos) = self.transfers.iter().position(|t| t.id == tr.id) {
            let prev_bytes = self.transfers[pos].bytes;
            if tr.bytes > prev_bytes {
                self.total_transferred_bytes = self
                    .total_transferred_bytes
                    .saturating_add(tr.bytes - prev_bytes);
            }
            self.transfers[pos] = tr;
        } else {
            self.total_transferred_bytes = self.total_transferred_bytes.saturating_add(tr.bytes);
            if self.transfers.len() >= MAX_DISPLAY_TRANSFERS {
                self.transfers.pop_back();
            }
            self.transfers.push_front(tr);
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
    }

    fn select_next(&mut self) {
        let len = self.total_fleet_rows();
        if len == 0 {
            return;
        }
        let cur = self.table_state.selected().unwrap_or(0);
        self.table_state.select(Some((cur + 1) % len));
    }

    fn select_prev(&mut self) {
        let len = self.total_fleet_rows();
        if len == 0 {
            return;
        }
        let cur = self.table_state.selected().unwrap_or(0);
        let prev = if cur == 0 { len - 1 } else { cur - 1 };
        self.table_state.select(Some(prev));
    }

    fn active_filter(&self) -> &'static str {
        EVENT_FILTERS[self.filter_idx % EVENT_FILTERS.len()]
    }

    fn cycle_filter(&mut self) {
        self.filter_idx = (self.filter_idx + 1) % EVENT_FILTERS.len();
    }
}

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let mut stdout = io::stdout();
        let _ = execute!(stdout, LeaveAlternateScreen);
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

    // Query local hot loopback endpoints concurrently (takes <2ms total when daemon is up!).
    let (rbe_up, local_nodes, local_cache, local_jobs, local_xfers) = if !force_hub {
        tokio::join!(
            check_tcp_open(rbe_addr),
            try_local_nodes(),
            try_local_cache(),
            try_local_jobs(),
            try_local_transfers(),
        )
    } else {
        (check_tcp_open(rbe_addr).await, None, None, None, None)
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
        fetch_recent_jobs(host, 15).await.unwrap_or_default()
    };

    let transfers = local_xfers.unwrap_or_default();

    DashMsg::Snapshot {
        nodes,
        containers,
        direct_peers,
        tiers,
        jobs,
        transfers,
        rbe_up,
        control_up,
        upstream_rtt_ms,
    }
}

/// Subscribe to the local daemon's live SSE event & transfer stream (`127.0.0.1:8981/local/events/stream`).
/// Reconnects automatically if the daemon restarts.
async fn spawn_sse_listener(tx: mpsc::UnboundedSender<DashMsg>) {
    // Load initial recent ring buffers first.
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

    let (tx, mut rx) = mpsc::unbounded_channel::<DashMsg>();
    let (refresh_tx, mut refresh_rx) = mpsc::unbounded_channel::<bool>();

    // Fast 250ms loopback poller (reads hot local daemon cache in <2ms, or hub on `r`).
    let tx_poll = tx.clone();
    let cfg_poll = cfg.clone();
    let host_poll = host.clone();
    let poll_task = tokio::spawn(async move {
        let initial = poll_snapshot(&cfg_poll, &host_poll, false).await;
        let _ = tx_poll.send(initial);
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

    // Background real-time SSE event + transfer stream listener.
    let sse_task = tokio::spawn(spawn_sse_listener(tx));

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let _guard = TerminalGuard;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let host_label = format!("{} ({})", host_name, host.url);
    let self_node_id = cfg
        .agent
        .as_ref()
        .and_then(|a| a.name.as_ref().map(|n| n.as_str().to_owned()));
    let mut app = DashApp::new(host_label, self_node_id);
    app.push_event(MeshEvent {
        ts_epoch_ms: now_ms(),
        kind: "system".to_owned(),
        level: "info".to_owned(),
        source: "dash".to_owned(),
        message: "streaming live mesh telemetry, cloud containers & transfers (4Hz)".to_owned(),
    });

    loop {
        while let Ok(msg) = rx.try_recv() {
            match msg {
                DashMsg::Snapshot {
                    nodes,
                    containers,
                    direct_peers,
                    tiers,
                    jobs,
                    transfers,
                    rbe_up,
                    control_up,
                    upstream_rtt_ms,
                } => {
                    app.nodes = nodes;
                    app.containers = containers;
                    app.direct_peers = direct_peers;
                    app.tiers = tiers;
                    app.jobs = jobs;
                    for tr in transfers {
                        app.upsert_transfer(tr);
                    }
                    app.rbe_up = rbe_up;
                    app.control_up = control_up;
                    app.upstream_rtt_ms = upstream_rtt_ms;
                    app.clamp_selection();
                }
                DashMsg::Event(ev) => app.push_event(ev),
                DashMsg::Transfer(tr) => app.upsert_transfer(tr),
            }
        }

        terminal.draw(|f| draw_ui(f, &mut app))?;

        if event::poll(Duration::from_millis(80))?
            && let CEvent::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => break,
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                KeyCode::Down | KeyCode::Char('j') => app.select_next(),
                KeyCode::Up | KeyCode::Char('k') => app.select_prev(),
                KeyCode::Char('f') => app.cycle_filter(),
                KeyCode::Char('c') => {
                    app.events.clear();
                    app.transfers.clear();
                }
                KeyCode::Char('r') => {
                    let _ = refresh_tx.send(true);
                    app.push_event(MeshEvent {
                        ts_epoch_ms: now_ms(),
                        kind: "system".to_owned(),
                        level: "info".to_owned(),
                        source: "dash".to_owned(),
                        message: "forced live hub refresh".to_owned(),
                    });
                }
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
    let sse_task = tokio::spawn(spawn_sse_listener(tx_sse));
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
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Percentage(50),
            Constraint::Min(9),
            Constraint::Length(1),
        ])
        .split(area);

    draw_header(f, app, root[0]);

    let mid = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(65), Constraint::Percentage(35)])
        .split(root[1]);
    draw_nodes_table(f, app, mid[0]);

    let right_col = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(54), Constraint::Percentage(46)])
        .split(mid[1]);
    draw_selected_node(f, app, right_col[0]);
    draw_cache_tiers(f, app, right_col[1]);

    let bot = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(root[2]);
    draw_event_stream(f, app, bot[0]);

    let bot_right = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(62), Constraint::Percentage(38)])
        .split(bot[1]);
    draw_transfers_panel(f, app, bot_right[0]);
    draw_jobs_panel(f, app, bot_right[1]);

    draw_footer(f, app, root[3]);
}

fn draw_header(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let spinner = SPINNER_FRAMES[app.tick % SPINNER_FRAMES.len()];
    let online = app.nodes.iter().filter(|n| n.online).count();
    let offline = app.nodes.len().saturating_sub(online);
    let active_jobs: u32 = app
        .nodes
        .iter()
        .filter(|n| n.online)
        .map(|n| n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0))
        .sum::<u32>()
        + app
            .containers
            .iter()
            .map(|c| c.active_sessions)
            .sum::<u32>();
    let lan_count = app.direct_peers.values().filter(|p| p.direct).count();
    let cloud_running = app
        .containers
        .iter()
        .filter(|c| c.status == "running")
        .count();
    let cloud_total = app.containers.len();

    let rbe_badge = if app.rbe_up {
        Span::styled("RBE ●", Style::default().fg(Color::Green))
    } else {
        Span::styled("RBE ○", Style::default().fg(Color::DarkGray))
    };
    let ctrl_badge = if app.control_up {
        Span::styled("LAN ●", Style::default().fg(Color::Cyan))
    } else {
        Span::styled("LAN ○", Style::default().fg(Color::DarkGray))
    };
    let jobs_badge = if active_jobs > 0 {
        Span::styled(
            format!("{active_jobs} running"),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled("idle", Style::default().fg(Color::DarkGray))
    };
    let cloud_badge = if cloud_running > 0 {
        Span::styled(
            format!(" · ☁ {cloud_running}/{cloud_total}"),
            Style::default()
                .fg(Color::Rgb(249, 115, 22))
                .add_modifier(Modifier::BOLD),
        )
    } else if cloud_total > 0 {
        Span::styled(
            format!(" · ☁ {cloud_total} warm"),
            Style::default().fg(Color::Cyan),
        )
    } else {
        Span::styled(" · ☁ 0", Style::default().fg(Color::DarkGray))
    };

    let line = Line::from(vec![
        Span::styled(
            format!(" {spinner} cloudbuild mesh "),
            Style::default()
                .fg(Color::Rgb(249, 115, 22))
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("│ ", Style::default().fg(Color::DarkGray)),
        Span::styled(
            format!("{online} online"),
            Style::default().fg(Color::Green),
        ),
        Span::styled(
            format!(" · {offline} off · {lan_count} LAN"),
            Style::default().fg(Color::DarkGray),
        ),
        cloud_badge,
        Span::styled("  │ ", Style::default().fg(Color::DarkGray)),
        jobs_badge,
        Span::styled("  │ ", Style::default().fg(Color::DarkGray)),
        rbe_badge,
        Span::raw(" "),
        ctrl_badge,
        Span::styled(
            format!(
                "  │ xfer:{} hits:{}",
                format_bytes(app.total_transferred_bytes),
                app.cache_hits
            ),
            Style::default().fg(Color::Gray),
        ),
    ]);

    let header = Paragraph::new(line).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                format!(" {} ", app.host_label),
                Style::default().fg(Color::DarkGray),
            )),
    );
    f.render_widget(header, area);
}

fn draw_nodes_table(f: &mut ratatui::Frame<'_>, app: &mut DashApp, area: Rect) {
    let header_cells = [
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
    .map(|h| {
        Cell::from(h).style(
            Style::default()
                .fg(Color::DarkGray)
                .add_modifier(Modifier::BOLD),
        )
    });
    let header = Row::new(header_cells).height(1);

    let mut rows: Vec<Row> = app
        .nodes
        .iter()
        .map(|n| {
            let (status_text, status_style) = if n.online {
                ("● online", Style::default().fg(Color::Green))
            } else {
                ("○ offline", Style::default().fg(Color::DarkGray))
            };
            let (lat_text, lat_style) = if !n.online {
                ("-".to_owned(), Style::default().fg(Color::DarkGray))
            } else if app
                .self_node_id
                .as_deref()
                .is_some_and(|me| me.eq_ignore_ascii_case(n.node_id.as_str()))
            {
                ("local".to_owned(), Style::default().fg(Color::DarkGray))
            } else if let Some(p) = app.direct_peers.get(n.node_id.as_str())
                && p.direct
            {
                (
                    format!("{}ms lan", p.latency_ms),
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )
            } else if let Some(ms) = app.upstream_rtt_ms {
                (format!("{ms}ms hub"), Style::default().fg(Color::DarkGray))
            } else {
                ("hub".to_owned(), Style::default().fg(Color::DarkGray))
            };

            let active = n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0);
            let max_c = n.capabilities.max_concurrency.max(1);
            let filled = (active as usize).min(max_c as usize);
            let empty = (max_c as usize).saturating_sub(filled);
            let slots = format!(
                "{}{} {active}/{max_c}",
                "█".repeat(filled),
                "░".repeat(empty)
            );
            let slots_style = if active > 0 {
                Style::default().fg(Color::Yellow)
            } else {
                Style::default().fg(Color::DarkGray)
            };

            let ram = match &n.telemetry {
                Some(t) if n.capabilities.total_memory_mb > 0 => format!(
                    "{:.0}/{:.0}G",
                    t.free_memory_mb as f64 / 1024.0,
                    n.capabilities.total_memory_mb as f64 / 1024.0
                ),
                _ if n.capabilities.total_memory_mb > 0 => {
                    format!("-/{:.0}G", n.capabilities.total_memory_mb as f64 / 1024.0)
                }
                _ => "-".to_owned(),
            };

            let load = match &n.telemetry {
                Some(t) if n.online => format!("{:.1}", t.load_avg_1m),
                _ => "-".to_owned(),
            };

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

            let name_style = if n.online {
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };

            Row::new(vec![
                Cell::from(n.node_id.as_str()).style(name_style),
                Cell::from(status_text).style(status_style),
                Cell::from(lat_text).style(lat_style),
                Cell::from(format!("{}/{}", n.capabilities.os, n.capabilities.arch)),
                Cell::from(slots).style(slots_style),
                Cell::from(ram),
                Cell::from(load),
                Cell::from(roles_str),
            ])
        })
        .collect();

    // Append active / warm Cloudflare Containers right into the Fleet table!
    for c in &app.containers {
        let is_running = c.status == "running";
        let (st_text, st_style) = if is_running {
            (
                "● running",
                Style::default()
                    .fg(Color::Rgb(249, 115, 22))
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            ("◐ warm", Style::default().fg(Color::Cyan))
        };
        let lat = match app.upstream_rtt_ms {
            Some(ms) => format!("{ms}ms cf"),
            None => "cloud".to_owned(),
        };
        let slots = if is_running {
            format!("█ {}/1", c.active_sessions)
        } else {
            "░ 0/1".to_owned()
        };
        rows.push(Row::new(vec![
            Cell::from(format!("☁ {}", c.workspace_id)).style(
                Style::default()
                    .fg(Color::Rgb(249, 115, 22))
                    .add_modifier(Modifier::BOLD),
            ),
            Cell::from(st_text).style(st_style),
            Cell::from(lat).style(Style::default().fg(Color::DarkGray)),
            Cell::from("linux/x86_64"),
            Cell::from(slots).style(if is_running {
                Style::default().fg(Color::Yellow)
            } else {
                Style::default().fg(Color::DarkGray)
            }),
            Cell::from("cf"),
            Cell::from("-"),
            Cell::from(format!("cloudflare-container ({} jobs)", c.total_jobs)),
        ]));
    }

    let title = if app.containers.is_empty() {
        " Mesh Fleet ".to_owned()
    } else {
        format!(
            " Mesh Fleet ({} nodes · {} cloud containers) ",
            app.nodes.len(),
            app.containers.len()
        )
    };

    let table = Table::new(
        rows,
        [
            Constraint::Length(13),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(9),
            Constraint::Length(8),
            Constraint::Length(6),
            Constraint::Min(12),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                title,
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    )
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(39, 39, 42))
            .add_modifier(Modifier::BOLD),
    )
    .highlight_symbol("▸ ");

    f.render_stateful_widget(table, area, &mut app.table_state);
}

fn draw_selected_node(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let sel = app.table_state.selected();
    let (title, lines) = match sel {
        Some(idx) if idx < app.nodes.len() => {
            let n = &app.nodes[idx];
            let mut out = vec![Line::from(vec![
                Span::styled("Host: ", Style::default().fg(Color::DarkGray)),
                Span::raw(format!(
                    "{} ({}c · {} jobs total)",
                    n.capabilities.hostname, n.capabilities.cpu_cores, n.total_jobs
                )),
            ])];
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
                    Span::styled("GPU:  ", Style::default().fg(Color::DarkGray)),
                    Span::styled(gpu_str, Style::default().fg(Color::Magenta)),
                ]));
            }
            if let Some(sc) = &n.capabilities.storage {
                out.push(Line::from(vec![
                    Span::styled("CAS:  ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        format!(
                            "{} ({:.1}/{:.0}G)",
                            sc.url,
                            sc.used_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                            sc.max_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
                        ),
                        Style::default().fg(Color::Green),
                    ),
                ]));
            }
            if let Some(rc) = &n.capabilities.relay {
                out.push(Line::from(vec![
                    Span::styled("Relay:", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        format!(" {} -> {}", rc.url, rc.upstream),
                        Style::default().fg(Color::Cyan),
                    ),
                ]));
            }
            if let Some(t) = &n.telemetry
                && !t.warm_workspaces.is_empty()
            {
                out.push(Line::from(vec![
                    Span::styled("Warm: ", Style::default().fg(Color::DarkGray)),
                    Span::raw(format!("{} workspaces", t.warm_workspaces.len())),
                ]));
            }
            if !n.capabilities.toolchains.is_empty() {
                out.push(Line::from(vec![
                    Span::styled("Tools:", Style::default().fg(Color::DarkGray)),
                    Span::raw(format!(" {}", n.capabilities.toolchains.join(", "))),
                ]));
            }
            (format!(" Node: {} ", n.node_id), out)
        }
        Some(idx) if idx - app.nodes.len() < app.containers.len() => {
            let c = &app.containers[idx - app.nodes.len()];
            let out = vec![
                Line::from(vec![
                    Span::styled("Type:      ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        "Cloudflare Container (BuildBox DO)",
                        Style::default().fg(Color::Rgb(249, 115, 22)),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Workspace: ", Style::default().fg(Color::DarkGray)),
                    Span::raw(c.workspace_id.clone()),
                ]),
                Line::from(vec![
                    Span::styled("Status:    ", Style::default().fg(Color::DarkGray)),
                    Span::raw(format!(
                        "{} ({} active, {} total jobs)",
                        c.status, c.active_sessions, c.total_jobs
                    )),
                ]),
                Line::from(vec![
                    Span::styled("Started:   ", Style::default().fg(Color::DarkGray)),
                    Span::raw(c.started_at.clone()),
                ]),
            ];
            (format!(" Cloud Container: {} ", c.workspace_id), out)
        }
        _ => (
            " Node Inspector ".to_owned(),
            vec![Line::from(Span::styled(
                "Waiting for mesh telemetry...",
                Style::default().fg(Color::DarkGray),
            ))],
        ),
    };

    let p = Paragraph::new(lines).wrap(Wrap { trim: true }).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                title,
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, area);
}

fn draw_cache_tiers(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let lines: Vec<Line> = if app.tiers.is_empty() {
        vec![Line::from(Span::styled(
            "Probing cache tiers...",
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        app.tiers
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let (dot, style) = if t.reachable {
                    match t.latency_ms {
                        Some(0) => ("● local".to_owned(), Style::default().fg(Color::Green)),
                        Some(ms) => (format!("● {ms:>3}ms"), Style::default().fg(Color::Cyan)),
                        None => ("● ok".to_owned(), Style::default().fg(Color::Green)),
                    }
                } else {
                    ("○ off".to_owned(), Style::default().fg(Color::DarkGray))
                };
                let usage = match (t.used_bytes, t.max_bytes) {
                    (Some(u), Some(m)) if m > 0 => format!(
                        " {:.2}/{:.0}G",
                        u as f64 / (1024.0 * 1024.0 * 1024.0),
                        m as f64 / (1024.0 * 1024.0 * 1024.0)
                    ),
                    _ => String::new(),
                };
                Line::from(vec![
                    Span::styled(
                        format!("L{} ", i + 1),
                        Style::default()
                            .fg(Color::Yellow)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("{:<15} ", t.name),
                        Style::default().fg(Color::White),
                    ),
                    Span::styled(dot, style),
                    Span::styled(usage, Style::default().fg(Color::DarkGray)),
                ])
            })
            .collect()
    };

    let p = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                " Tiered Cache ",
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, area);
}

fn draw_transfers_panel(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let max_lines = area.height.saturating_sub(2) as usize;
    let active_count = app
        .transfers
        .iter()
        .filter(|t| t.status == "active")
        .count();
    let lines: Vec<Line> = if app.transfers.is_empty() {
        vec![Line::from(Span::styled(
            "No transfers yet — syncs, artifacts & cache hits appear here.",
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        app.transfers
            .iter()
            .take(max_lines.max(1))
            .map(|tr| {
                let (icon, icon_color) = match tr.status.as_str() {
                    "active" => ("▶", Color::Yellow),
                    "done" => ("✓", Color::Green),
                    _ => ("✗", Color::Red),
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
                let route_color = match tr.kind.as_str() {
                    "sync" => Color::Cyan,
                    "artifact" => Color::Magenta,
                    "cache" => Color::Green,
                    _ => Color::Blue,
                };
                Line::from(vec![
                    Span::styled(format!("{icon} "), Style::default().fg(icon_color)),
                    Span::styled(
                        format!("{} ──▶ {} ", tr.from, tr.to),
                        Style::default()
                            .fg(route_color)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("{size_str}{rate_str} "),
                        Style::default().fg(Color::White),
                    ),
                    Span::styled(tr.label.clone(), Style::default().fg(Color::DarkGray)),
                ])
            })
            .collect()
    };

    let title = if active_count > 0 {
        format!(" Data Transfers ({active_count} active) ")
    } else {
        format!(" Data Transfers ({}) ", app.transfers.len())
    };

    let p = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                title,
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, area);
}

fn draw_event_stream(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let filter = app.active_filter();
    let max_lines = area.height.saturating_sub(2) as usize;
    let lines: Vec<Line> = app
        .events
        .iter()
        .filter(|e| filter == "all" || e.kind == filter)
        .take(max_lines.max(1))
        .map(|ev| {
            let ts = format_hms(ev.ts_epoch_ms);
            let (tag, color) = match ev.kind.as_str() {
                "cache" => ("CACHE", Color::Green),
                "route" => ("ROUTE", Color::Cyan),
                "job" => ("JOB  ", Color::Yellow),
                "node" => ("NODE ", Color::Magenta),
                "rbe" => ("RBE  ", Color::Blue),
                _ => ("SYS  ", Color::DarkGray),
            };
            let msg_color = match ev.level.as_str() {
                "ok" => Color::White,
                "warn" => Color::Yellow,
                "err" => Color::Red,
                _ => Color::Gray,
            };
            Line::from(vec![
                Span::styled(format!("{ts} "), Style::default().fg(Color::DarkGray)),
                Span::styled(
                    format!("[{tag}] "),
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                ),
                Span::styled(
                    format!("{:<11} ", ev.source),
                    Style::default().fg(Color::White),
                ),
                Span::styled(ev.message.clone(), Style::default().fg(msg_color)),
            ])
        })
        .collect();

    let p = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                format!(" Live Stream (filter: {filter}) "),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, area);
}

fn draw_jobs_panel(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let max_lines = area.height.saturating_sub(2) as usize;
    let lines: Vec<Line> = if app.jobs.is_empty() {
        vec![Line::from(Span::styled(
            "No recent hub jobs yet.",
            Style::default().fg(Color::DarkGray),
        ))]
    } else {
        app.jobs
            .iter()
            .take(max_lines.max(1))
            .map(|j| {
                let (icon, color) = match j.status.as_str() {
                    "working" | "running" | "queued" => ("●", Color::Yellow),
                    "completed" => ("✓", Color::Green),
                    "failed" | "cancelled" => ("✗", Color::Red),
                    _ => ("·", Color::Gray),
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
                    Span::styled(format!("{node:<10} "), Style::default().fg(Color::Cyan)),
                    Span::styled(cmd, Style::default().fg(Color::White)),
                    Span::styled(dur, Style::default().fg(Color::DarkGray)),
                ])
            })
            .collect()
    };

    let p = Paragraph::new(lines).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                format!(" Recent Jobs ({}) ", app.jobs.len()),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
    );
    f.render_widget(p, area);
}

fn draw_footer(f: &mut ratatui::Frame<'_>, app: &DashApp, area: Rect) {
    let rtt = app
        .upstream_rtt_ms
        .map(|ms| format!("hub {ms}ms"))
        .unwrap_or_else(|| "hub --".to_owned());
    let line = Line::from(vec![
        Span::styled(" ↑/↓", Style::default().fg(Color::Yellow)),
        Span::raw(" select  "),
        Span::styled("r", Style::default().fg(Color::Yellow)),
        Span::raw(" refresh  "),
        Span::styled("f", Style::default().fg(Color::Yellow)),
        Span::raw(format!(" filter({})  ", app.active_filter())),
        Span::styled("c", Style::default().fg(Color::Yellow)),
        Span::raw(" clear  "),
        Span::styled("q", Style::default().fg(Color::Yellow)),
        Span::raw(" quit  "),
        Span::styled(
            format!("│ {rtt} · 4Hz"),
            Style::default().fg(Color::DarkGray),
        ),
    ]);
    f.render_widget(Paragraph::new(line), area);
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
