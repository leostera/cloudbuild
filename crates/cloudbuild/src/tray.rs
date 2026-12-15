//! Cross-platform desktop tray companion.
//!
//! On Linux, runs a pure-Rust StatusNotifierItem (SNI / AppIndicator) tray icon
//! over session D-Bus via `ksni` — zero Python, GTK, or external runtime deps.
//! Works natively on Ubuntu GNOME (`ubuntu-appindicators`), KDE Plasma, Waybar,
//! Sway, Hyprland, XFCE, and Cinnamon.
//!
//! On macOS, the native AppKit menu bar companion (`CloudBuild.app`) is bundled
//! and installed automatically by `cloudbuild daemon install`.

use anyhow::Result;

#[cfg(target_os = "linux")]
pub async fn run_tray() -> Result<i32> {
    linux::run_linux_tray().await
}

#[cfg(not(target_os = "linux"))]
pub async fn run_tray() -> Result<i32> {
    anyhow::bail!(
        "`cloudbuild daemon tray` is the Linux StatusNotifierItem tray; on macOS run `cloudbuild daemon install` to install ~/Applications/CloudBuild.app"
    )
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use anyhow::{Context, Result};
    use ksni::menu::StandardItem;
    use ksni::{Category, Icon, MenuItem, Status, ToolTip, Tray, TrayMethods};

    use crate::local_mesh::{LocalNodesSnapshot, try_local_nodes};

    struct CloudBuildTray {
        snapshot: Option<LocalNodesSnapshot>,
        load_history: [f64; 8],
        local_load_1m: f64,
        local_cores: u32,
        consecutive_failures: u32,
        shutdown_requested: Arc<AtomicBool>,
    }

    impl CloudBuildTray {
        fn new(shutdown_requested: Arc<AtomicBool>) -> Self {
            Self {
                snapshot: None,
                load_history: [0.0; 8],
                local_load_1m: read_linux_loadavg_1m(),
                local_cores: std::thread::available_parallelism()
                    .map(|n| n.get() as u32)
                    .unwrap_or(1)
                    .max(1),
                consecutive_failures: 0,
                shutdown_requested,
            }
        }

        fn apply_poll(&mut self, snap: Option<LocalNodesSnapshot>) {
            self.local_load_1m = read_linux_loadavg_1m();
            match snap {
                Some(s) => {
                    self.consecutive_failures = 0;
                    self.snapshot = Some(s);
                }
                None => {
                    self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                    if self.consecutive_failures >= 3 {
                        self.snapshot = None;
                    }
                }
            }
            self.load_history.rotate_left(1);
            self.load_history[7] = self.local_load_1m;
        }

        fn summary_metrics(&self) -> Option<TrayMetrics> {
            let snap = self.snapshot.as_ref()?;
            let online_nodes: Vec<_> = snap.nodes.iter().filter(|n| n.online).collect();
            let local_id = snap
                .self_node_id
                .clone()
                .unwrap_or_else(local_host_short_name);
            let active_jobs: u32 = online_nodes
                .iter()
                .map(|n| n.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0))
                .sum::<u32>()
                + snap
                    .containers
                    .iter()
                    .map(|c| c.active_sessions)
                    .sum::<u32>();
            let cluster_load: f64 = online_nodes
                .iter()
                .map(|n| {
                    if n.node_id.as_str() == local_id {
                        self.local_load_1m
                    } else {
                        f64::from(
                            n.telemetry
                                .as_ref()
                                .map(|t| t.load_avg_1m)
                                .unwrap_or(0.0),
                        )
                    }
                })
                .sum();
            let cluster_cores: u32 = online_nodes
                .iter()
                .map(|n| n.capabilities.cpu_cores)
                .sum::<u32>()
                .max(1);
            let local_pct = ((self.local_load_1m / f64::from(self.local_cores)) * 100.0).round() as u32;
            let cluster_pct = ((cluster_load / f64::from(cluster_cores)) * 100.0).round() as u32;

            Some(TrayMetrics {
                local_id,
                local_load: self.local_load_1m,
                local_cores: self.local_cores,
                local_pct,
                cluster_load,
                cluster_cores,
                cluster_pct,
                active_jobs,
                online_count: online_nodes.len(),
            })
        }

        fn compact_label(&self) -> String {
            let Some(m) = self.summary_metrics() else {
                return "off".to_owned();
            };
            let local_s = format_compact_load(m.local_load);
            let cluster_s = format_compact_load(m.cluster_load);
            if m.active_jobs > 0 {
                format!("{}⚡ {local_s}/{cluster_s}", m.active_jobs)
            } else {
                format!("{local_s}/{cluster_s}")
            }
        }
    }

    struct TrayMetrics {
        local_id: String,
        local_load: f64,
        local_cores: u32,
        local_pct: u32,
        cluster_load: f64,
        cluster_cores: u32,
        cluster_pct: u32,
        active_jobs: u32,
        online_count: usize,
    }

    impl Tray for CloudBuildTray {
        fn id(&self) -> String {
            "dev.cloudbuild.tray".to_owned()
        }

        fn category(&self) -> Category {
            Category::SystemServices
        }

        fn status(&self) -> Status {
            Status::Active
        }

        fn title(&self) -> String {
            format!("CloudBuild {}", self.compact_label())
        }

        fn activate(&mut self, _x: i32, _y: i32) {
            open_dash_in_terminal();
        }

        fn x_ayatana_label(&self) -> String {
            self.compact_label()
        }

        fn x_ayatana_label_guide(&self) -> String {
            "9⚡ 99.9/999".to_owned()
        }

        fn icon_pixmap(&self) -> Vec<Icon> {
            let online = self
                .snapshot
                .as_ref()
                .map(|s| s.nodes.iter().any(|n| n.online))
                .unwrap_or(false);
            let active = self
                .summary_metrics()
                .map(|m| m.active_jobs > 0)
                .unwrap_or(false);
            vec![render_sparkline_argb32(&self.load_history, active, online)]
        }

        fn tool_tip(&self) -> ToolTip {
            let Some(m) = self.summary_metrics() else {
                return ToolTip {
                    title: "CloudBuild (offline)".to_owned(),
                    description: "Local daemon not reachable on 127.0.0.1:8981".to_owned(),
                    ..Default::default()
                };
            };
            ToolTip {
                title: format!("CloudBuild — {} (local / cluster)", self.compact_label()),
                description: format!(
                    "This host ({}): load {:.1} ({}% of {}c)\nCluster ({} online): load {:.1} ({}% of {}c) · {} active",
                    m.local_id,
                    m.local_load,
                    m.local_pct,
                    m.local_cores,
                    m.online_count,
                    m.cluster_load,
                    m.cluster_pct,
                    m.cluster_cores,
                    m.active_jobs,
                ),
                ..Default::default()
            }
        }

        fn menu(&self) -> Vec<MenuItem<Self>> {
            let mut items: Vec<MenuItem<Self>> = vec![
                StandardItem {
                    label: "Open cloudbuild dash".to_owned(),
                    activate: Box::new(|_| open_dash_in_terminal()),
                    ..Default::default()
                }
                .into(),
                MenuItem::Separator,
            ];

            if let (Some(snap), Some(m)) = (&self.snapshot, self.summary_metrics()) {
                items.push(
                    StandardItem {
                        label: format!(
                            "Local ({}): {:.1} ({}%)  ·  Cluster: {:.1} ({}%)",
                            m.local_id, m.local_load, m.local_pct, m.cluster_load, m.cluster_pct
                        ),
                        enabled: false,
                        ..Default::default()
                    }
                    .into(),
                );
                items.push(MenuItem::Separator);

                let mut sorted = snap.nodes.clone();
                sorted.sort_by(|a, b| {
                    b.online
                        .cmp(&a.online)
                        .then_with(|| a.node_id.as_str().cmp(b.node_id.as_str()))
                });

                for node in sorted {
                    let is_self = node.node_id.as_str() == m.local_id;
                    let dot = if node.online { "●" } else { "○" };
                    let load_str = if !node.online {
                        "-".to_owned()
                    } else if is_self {
                        format!("{:.1}", self.local_load_1m)
                    } else {
                        format!(
                            "{:.1}",
                            node.telemetry
                                .as_ref()
                                .map(|t| t.load_avg_1m)
                                .unwrap_or(0.0)
                        )
                    };
                    let jobs_str = if node.online {
                        format!(
                            "{}/{}",
                            node.telemetry.as_ref().map(|t| t.active_jobs).unwrap_or(0),
                            node.capabilities.max_concurrency.max(1)
                        )
                    } else {
                        "-".to_owned()
                    };
                    let lat_str = if !node.online {
                        "offline".to_owned()
                    } else if is_self {
                        "this host".to_owned()
                    } else if let Some(p) = snap.direct_peers.get(node.node_id.as_str())
                        && p.direct
                    {
                        format!("{}ms lan", p.latency_ms)
                    } else if let Some(hub) = snap.upstream_rtt_ms {
                        format!("{hub}ms hub")
                    } else {
                        "hub".to_owned()
                    };
                    items.push(
                        StandardItem {
                            label: format!(
                                "{dot} {}  ·  load {load_str}  ·  {jobs_str}  ·  {lat_str}",
                                node.node_id
                            ),
                            enabled: false,
                            ..Default::default()
                        }
                        .into(),
                    );
                }

                if !snap.containers.is_empty() {
                    items.push(MenuItem::Separator);
                    for c in &snap.containers {
                        items.push(
                            StandardItem {
                                label: format!(
                                    "☁ {}  ·  {} ({}/1)",
                                    c.workspace_id, c.status, c.active_sessions
                                ),
                                enabled: false,
                                ..Default::default()
                            }
                            .into(),
                        );
                    }
                }
            } else {
                items.push(
                    StandardItem {
                        label: "Local daemon not reachable".to_owned(),
                        enabled: false,
                        ..Default::default()
                    }
                    .into(),
                );
            }

            items.push(MenuItem::Separator);
            items.push(
                StandardItem {
                    label: "Restart local daemon".to_owned(),
                    activate: Box::new(|_| {
                        let _ = Command::new("systemctl")
                            .args(["--user", "restart", "cloudbuild-agent.service"])
                            .spawn();
                    }),
                    ..Default::default()
                }
                .into(),
            );
            items.push(
                StandardItem {
                    label: "Quit CloudBuild Tray".to_owned(),
                    activate: Box::new(|tray: &mut Self| {
                        tray.shutdown_requested.store(true, Ordering::SeqCst);
                    }),
                    ..Default::default()
                }
                .into(),
            );

            items
        }
    }

    pub async fn run_linux_tray() -> Result<i32> {
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut tray = CloudBuildTray::new(shutdown.clone());
        tray.apply_poll(try_local_nodes().await);

        let handle = tray
            .assume_sni_available(true)
            .spawn()
            .await
            .context("connecting to session D-Bus StatusNotifierWatcher")?;

        let mut interval = tokio::time::interval(Duration::from_secs(2));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    let snap = try_local_nodes().await;
                    let alive = handle
                        .update(move |t| {
                            t.apply_poll(snap);
                        })
                        .await;
                    if alive.is_none() || shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    break;
                }
            }
        }

        handle.shutdown().await;
        Ok(0)
    }

    fn read_linux_loadavg_1m() -> f64 {
        fs::read_to_string("/proc/loadavg")
            .ok()
            .and_then(|s| s.split_whitespace().next().and_then(|v| v.parse::<f64>().ok()))
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0)
    }

    fn local_host_short_name() -> String {
        fs::read_to_string("/etc/hostname")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "localhost".to_owned())
    }

    fn format_compact_load(value: f64) -> String {
        if value >= 100.0 {
            format!("{value:.0}")
        } else {
            format!("{value:.1}")
        }
    }

    /// Renders a 24×24 ARGB32 (network byte order) 8-bar mini-sparkline matching
    /// the macOS menu bar icon.
    fn render_sparkline_argb32(values: &[f64; 8], active: bool, online: bool) -> Icon {
        let width: i32 = 24;
        let height: i32 = 24;
        let mut data = vec![0u8; (width * height * 4) as usize];

        let max_val = values
            .iter()
            .copied()
            .fold(4.0_f64, f64::max)
            .max(4.0);

        let (a, r, g, b): (u8, u8, u8, u8) = if !online {
            (0x90, 0x99, 0x99, 0x99)
        } else if active {
            (0xFF, 0xFA, 0x73, 0x17) // Grafana orange
        } else {
            (0xFF, 0xF2, 0xF4, 0xF8) // crisp light bar for dark Linux panels
        };

        // 8 bars × 2px wide + 1px gap = 23px centered inside 24px width
        for (i, &v) in values.iter().enumerate() {
            let norm = (v / max_val).clamp(0.15, 1.0);
            let bar_h = ((height - 6) as f64 * norm).round().max(3.0) as i32;
            let x0 = (i as i32) * 3;
            let y_top = (height - 3 - bar_h).clamp(2, height - 3);
            let y_bot = height - 3;

            for y in y_top..y_bot {
                for x in x0..(x0 + 2).min(width) {
                    let idx = ((y * width + x) * 4) as usize;
                    data[idx] = a;
                    data[idx + 1] = r;
                    data[idx + 2] = g;
                    data[idx + 3] = b;
                }
            }
        }

        Icon {
            width,
            height,
            data,
        }
    }

    fn open_dash_in_terminal() {
        let bin = std::env::current_exe()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| "cloudbuild".to_owned());

        if let Ok(term) = std::env::var("CLOUDBUILD_TERMINAL")
            && !term.trim().is_empty()
            && Command::new(&term).args(["-e", &bin, "dash"]).spawn().is_ok()
        {
            return;
        }

        let candidates: &[(&str, &[&str])] = &[
            ("ghostty", &["-e"]),
            ("wezterm", &["start", "--"]),
            ("kitty", &[]),
            ("alacritty", &["-e"]),
            ("gnome-terminal", &["--"]),
            ("ptyxis", &["--"]),
            ("konsole", &["-e"]),
            ("x-terminal-emulator", &["-e"]),
        ];

        for (prog, prefix) in candidates {
            let mut cmd = Command::new(prog);
            cmd.args(*prefix).arg(&bin).arg("dash");
            if cmd.spawn().is_ok() {
                return;
            }
        }
    }
}
