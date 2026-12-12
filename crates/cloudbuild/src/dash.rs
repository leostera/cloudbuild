//! `cloudbuild dash` — Real-time streaming Build Mesh TUI (ratatui + crossterm)
//! and `--json` live NDJSON event stream.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IsTerminal};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use cloudbuild_protocol::NodeSummary;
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
    DEFAULT_LOCAL_CONTROL_LISTEN, DirectPeerProbe, JobSummary, MeshEvent, fetch_recent_jobs,
    try_local_cache, try_local_events, try_local_jobs, try_local_nodes,
};
use crate::relay::{ResolvedCacheTierInfo, build_tiered_cas};

const MAX_DISPLAY_EVENTS: usize = 300;
const SPINNER_FRAMES: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const EVENT_FILTERS: &[&str] = &["all", "cache", "route", "job", "node", "system"];

enum DashMsg {
    Snapshot {
        nodes: Vec<NodeSummary>,
        direct_peers: BTreeMap<String, DirectPeerProbe>,
        tiers: Vec<ResolvedCacheTierInfo>,
        jobs: Vec<JobSummary>,
        rbe_up: bool,
        control_up: bool,
        upstream_rtt_ms: Option<u64>,
    },
    Event(MeshEvent),
}

struct DashApp {
    host_label: String,
    nodes: Vec<NodeSummary>,
    direct_peers: BTreeMap<String, DirectPeerProbe>,
    tiers: Vec<ResolvedCacheTierInfo>,
    jobs: Vec<JobSummary>,
    events: VecDeque<MeshEvent>,
    table_state: TableState,
    filter_idx: usize,
    tick: usize,
    rbe_up: bool,
    control_up: bool,
    upstream_rtt_ms: Option<u64>,
    cache_hits: u64,
    cache_stores: u64,
    lan_routes: u64,
}

impl DashApp {
    fn new(host_label: String) -> Self {
        let mut table_state = TableState::default();
        table_state.select(Some(0));
        Self {
            host_label,
            nodes: Vec::new(),
            direct_peers: BTreeMap::new(),
            tiers: Vec::new(),
            jobs: Vec::new(),
            events: VecDeque::new(),
            table_state,
            filter_idx: 0,
            tick: 0,
            rbe_up: false,
            control_up: false,
            upstream_rtt_ms: None,
            cache_hits: 0,
            cache_stores: 0,
            lan_routes: 0,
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
    }

    fn clamp_selection(&mut self) {
        if self.nodes.is_empty() {
            self.table_state.select(None);
        } else {
            let cur = self.table_state.selected().unwrap_or(0);
            self.table_state
                .select(Some(cur.min(self.nodes.len().saturating_sub(1))));
        }
    }

    fn select_next(&mut self) {
        if self.nodes.is_empty() {
            return;
        }
        let cur = self.table_state.selected().unwrap_or(0);
        self.table_state.select(Some((cur + 1) % self.nodes.len()));
    }

    fn select_prev(&mut self) {
        if self.nodes.is_empty() {
            return;
        }
        let cur = self.table_state.selected().unwrap_or(0);
        let prev = if cur == 0 {
            self.nodes.len() - 1
        } else {
            cur - 1
        };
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
        tokio::time::timeout(Duration::from_millis(80), TcpStream::connect(addr)).await,
        Ok(Ok(_))
    )
}

async fn poll_snapshot(cfg: &Config, host: &HostConfig, force_hub: bool) -> DashMsg {
    let rbe_addr = cfg
        .rbe
        .as_ref()
        .map(|r| r.listen.as_str())
        .unwrap_or(DEFAULT_RBE_LISTEN);
    let rbe_up = check_tcp_open(rbe_addr).await;

    let mut control_up = false;
    let mut nodes = Vec::new();
    let mut direct_peers = BTreeMap::new();
    let mut upstream_rtt_ms = None;

    if !force_hub && let Some(snap) = try_local_nodes().await {
        control_up = true;
        nodes = snap.nodes;
        direct_peers = snap.direct_peers;
        upstream_rtt_ms = snap.upstream_rtt_ms;
    } else if let Ok(resp) = fetch_mesh_nodes(host).await {
        nodes = resp.nodes;
    }

    let tiers = if !force_hub && let Some(c) = try_local_cache().await {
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

    let jobs = if !force_hub && let Some(j) = try_local_jobs().await {
        control_up = true;
        j
    } else {
        fetch_recent_jobs(host, 15).await.unwrap_or_default()
    };

    DashMsg::Snapshot {
        nodes,
        direct_peers,
        tiers,
        jobs,
        rbe_up,
        control_up,
        upstream_rtt_ms,
    }
}

/// Subscribe to the local daemon's live SSE event stream (`127.0.0.1:8981/local/events/stream`).
/// Reconnects automatically if the daemon restarts.
async fn spawn_sse_listener(tx: mpsc::UnboundedSender<DashMsg>) {
    // Load initial recent event ring buffer first.
    if let Some(history) = try_local_events().await {
        for ev in history {
            let _ = tx.send(DashMsg::Event(ev));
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
                            if let Some(data) = line.strip_prefix("data:")
                                && let Ok(ev) = serde_json::from_str::<MeshEvent>(data.trim())
                                && tx.send(DashMsg::Event(ev)).is_err()
                            {
                                return;
                            }
                        }
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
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

    // Background snapshot poller (every 1s, or immediately on `r` keypress).
    let tx_poll = tx.clone();
    let cfg_poll = cfg.clone();
    let host_poll = host.clone();
    let poll_task = tokio::spawn(async move {
        let initial = poll_snapshot(&cfg_poll, &host_poll, false).await;
        let _ = tx_poll.send(initial);
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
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

    // Background real-time SSE event stream listener.
    let sse_task = tokio::spawn(spawn_sse_listener(tx));

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let _guard = TerminalGuard;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let host_label = format!("{} ({})", host_name, host.url);
    let mut app = DashApp::new(host_label);
    app.push_event(MeshEvent {
        ts_epoch_ms: now_ms(),
        kind: "system".to_owned(),
        level: "info".to_owned(),
        source: "dash".to_owned(),
        message: "streaming build mesh telemetry & events".to_owned(),
    });

    loop {
        while let Ok(msg) = rx.try_recv() {
            match msg {
                DashMsg::Snapshot {
                    nodes,
                    direct_peers,
                    tiers,
                    jobs,
                    rbe_up,
                    control_up,
                    upstream_rtt_ms,
                } => {
                    app.nodes = nodes;
                    app.direct_peers = direct_peers;
                    app.tiers = tiers;
                    app.jobs = jobs;
                    app.rbe_up = rbe_up;
                    app.control_up = control_up;
                    app.upstream_rtt_ms = upstream_rtt_ms;
                    app.clamp_selection();
                }
                DashMsg::Event(ev) => app.push_event(ev),
            }
        }

        terminal.draw(|f| draw_ui(f, &mut app))?;

        if event::poll(Duration::from_millis(120))?
            && let CEvent::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => break,
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                KeyCode::Down | KeyCode::Char('j') => app.select_next(),
                KeyCode::Up | KeyCode::Char('k') => app.select_prev(),
                KeyCode::Char('f') => app.cycle_filter(),
                KeyCode::Char('c') => app.events.clear(),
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
        let mut ticker = tokio::time::interval(Duration::from_secs(2));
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
            direct_peers: BTreeMap<String, DirectPeerProbe>,
            tiers: Vec<ResolvedCacheTierInfo>,
            jobs: Vec<JobSummary>,
            rbe_up: bool,
            control_up: bool,
        },
        Event {
            event: MeshEvent,
        },
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            msg = rx.recv() => match msg {
                Some(DashMsg::Snapshot { nodes, direct_peers, tiers, jobs, rbe_up, control_up, .. }) => {
                    println!("{}", serde_json::to_string(&StreamLine::Snapshot {
                        nodes, direct_peers, tiers, jobs, rbe_up, control_up
                    })?);
                }
                Some(DashMsg::Event(event)) => {
                    println!("{}", serde_json::to_string(&StreamLine::Event { event })?);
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
            Constraint::Percentage(52),
            Constraint::Min(8),
            Constraint::Length(1),
        ])
        .split(area);

    draw_header(f, app, root[0]);

    let mid = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(63), Constraint::Percentage(37)])
        .split(root[1]);
    draw_nodes_table(f, app, mid[0]);

    let right_col = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(mid[1]);
    draw_selected_node(f, app, right_col[0]);
    draw_cache_tiers(f, app, right_col[1]);

    let bot = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(62), Constraint::Percentage(38)])
        .split(root[2]);
    draw_event_stream(f, app, bot[0]);
    draw_jobs_panel(f, app, bot[1]);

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
        .sum();
    let lan_count = app.direct_peers.values().filter(|p| p.direct).count();

    let rbe_badge = if app.rbe_up {
        Span::styled("RBE :8980 ●", Style::default().fg(Color::Green))
    } else {
        Span::styled("RBE :8980 ○", Style::default().fg(Color::DarkGray))
    };
    let ctrl_badge = if app.control_up {
        Span::styled("LAN :8981 ●", Style::default().fg(Color::Cyan))
    } else {
        Span::styled("LAN :8981 ○", Style::default().fg(Color::DarkGray))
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
            format!(" · {offline} off · {lan_count} LAN  "),
            Style::default().fg(Color::DarkGray),
        ),
        Span::styled("│ ", Style::default().fg(Color::DarkGray)),
        jobs_badge,
        Span::styled("  │ ", Style::default().fg(Color::DarkGray)),
        rbe_badge,
        Span::raw("  "),
        ctrl_badge,
        Span::styled(
            format!(
                "  │ hits:{} stores:{} lan:{}",
                app.cache_hits, app.cache_stores, app.lan_routes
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
        "LINK",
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

    let rows: Vec<Row> = app
        .nodes
        .iter()
        .map(|n| {
            let (link_text, link_style) = if n.online {
                match app.direct_peers.get(n.node_id.as_str()) {
                    Some(p) if p.direct => (
                        format!("● LAN {}ms", p.latency_ms),
                        Style::default()
                            .fg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    ),
                    _ => ("● HUB".to_owned(), Style::default().fg(Color::Green)),
                }
            } else {
                ("○ OFF".to_owned(), Style::default().fg(Color::DarkGray))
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
                Cell::from(link_text).style(link_style),
                Cell::from(format!("{}/{}", n.capabilities.os, n.capabilities.arch)),
                Cell::from(slots).style(slots_style),
                Cell::from(ram),
                Cell::from(load),
                Cell::from(roles_str),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(13),
            Constraint::Length(12),
            Constraint::Length(14),
            Constraint::Length(10),
            Constraint::Length(9),
            Constraint::Length(6),
            Constraint::Min(14),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                " Mesh Nodes ",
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
    let lines = if let Some(idx) = app.table_state.selected()
        && let Some(n) = app.nodes.get(idx)
    {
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
        out
    } else {
        vec![Line::from(Span::styled(
            "Waiting for mesh telemetry...",
            Style::default().fg(Color::DarkGray),
        ))]
    };

    let title = app
        .table_state
        .selected()
        .and_then(|i| app.nodes.get(i))
        .map(|n| format!(" Node: {} ", n.node_id))
        .unwrap_or_else(|| " Node Inspector ".to_owned());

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
                        format!("{:<16} ", t.name),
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
        Span::styled(format!("│ {rtt}"), Style::default().fg(Color::DarkGray)),
    ]);
    f.render_widget(Paragraph::new(line), area);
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
