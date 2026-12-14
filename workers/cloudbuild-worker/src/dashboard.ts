// Interactive Web Control Plane served on `/` and `/ui/*`
// Persistent-sidebar high-density control plane modeled on spock cloud:
//   - Overview  (fleet KPIs, cluster CPU load vs overflow threshold, live nodes & running jobs)
//   - Jobs      (all running & recent /jobs + streaming builds, live stdout/stderr log viewer, Cancel)
//   - Nodes     (fleet health, load bars, slots, roles, direct LAN URLs, warm workspaces, containers)
//   - Cache     (R2 CAS storage, 7d hit rates by tool, GC history)
//   - Limits    (live KeystoneDB-backed ClusterConfig editor + interactive route previewer)
//   - MCP       (/mcp endpoint URL, client config snippet, live tool reference)

import type { WorkerEnv } from "./build-box.ts";
import { buildControlOverview } from "./control-api.ts";

function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function safeJsonForScript(value: unknown): string {
  return JSON.stringify(value).replaceAll("<", "\\u003c").replaceAll(">", "\\u003e");
}

export async function renderDashboardResponse(
  request: Request,
  env: WorkerEnv,
): Promise<Response> {
  const url = new URL(request.url);
  const host = url.hostname;
  const origin = url.origin;
  const initialOverview = await buildControlOverview(env, origin);

  const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>CloudBuild Control Plane · ${escapeHtml(host)}</title>
<style>
  :root {
    --bg: #f6f7f9;
    --sidebar: #ffffff;
    --panel: #ffffff;
    --panel-alt: #f9fafb;
    --border: #e5e7eb;
    --border-strong: #d1d5db;
    --text: #111827;
    --muted: #6b7280;
    --accent: #f97316;
    --accent-soft: #fff7ed;
    --accent-border: #fed7aa;
    --ok: #16a34a;
    --ok-bg: #f0fdf4;
    --warn: #d97706;
    --warn-bg: #fffbeb;
    --bad: #dc2626;
    --bad-bg: #fef2f2;
    --info: #2563eb;
    --info-bg: #eff6ff;
    --code-bg: #111827;
    --code-fg: #f3f4f6;
    --shadow: 0 1px 2px rgba(17, 24, 39, 0.05);
  }
  html.dark {
    --bg: #0b0d12;
    --sidebar: #11141c;
    --panel: #141822;
    --panel-alt: #191e2b;
    --border: #23293a;
    --border-strong: #31394f;
    --text: #f3f4f6;
    --muted: #9ca3af;
    --accent: #fb923c;
    --accent-soft: rgba(249, 115, 22, 0.14);
    --accent-border: rgba(249, 115, 22, 0.35);
    --ok: #4ade80;
    --ok-bg: rgba(34, 197, 94, 0.14);
    --warn: #fbbf24;
    --warn-bg: rgba(245, 158, 11, 0.14);
    --bad: #f87171;
    --bad-bg: rgba(239, 68, 68, 0.14);
    --info: #60a5fa;
    --info-bg: rgba(59, 130, 246, 0.14);
    --code-bg: #090b10;
    --code-fg: #e5e7eb;
    --shadow: none;
  }
  * { box-sizing: border-box; }
  html, body { height: 100%; margin: 0; }
  body {
    background: var(--bg);
    color: var(--text);
    font: 13.5px/1.5 -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif;
    display: flex;
    overflow: hidden;
  }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-size: 12.5px; }
  .muted { color: var(--muted); }

  /* Sidebar */
  aside.sidebar {
    width: 232px;
    flex-shrink: 0;
    background: var(--sidebar);
    border-right: 1px solid var(--border);
    display: flex;
    flex-direction: column;
    height: 100vh;
  }
  .brand {
    padding: 16px 16px 14px;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .brand-mark {
    width: 28px;
    height: 28px;
    border-radius: 7px;
    background: var(--accent);
    color: #fff;
    font-weight: 800;
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 13px;
    letter-spacing: -0.04em;
  }
  .brand-title { font-weight: 700; font-size: 14px; letter-spacing: -0.01em; }
  .brand-host { font-size: 11px; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 158px; }
  nav.nav { padding: 10px 8px; flex: 1; display: flex; flex-direction: column; gap: 2px; }
  .nav-btn {
    width: 100%;
    border: 0;
    background: transparent;
    color: var(--text);
    font: inherit;
    font-weight: 500;
    padding: 8px 10px;
    border-radius: 7px;
    cursor: pointer;
    display: flex;
    align-items: center;
    justify-content: space-between;
    text-align: left;
  }
  .nav-btn:hover { background: var(--panel-alt); }
  .nav-btn.active {
    background: var(--accent-soft);
    color: var(--accent);
    font-weight: 600;
  }
  .nav-pill {
    font-size: 11px;
    font-weight: 600;
    padding: 1px 7px;
    border-radius: 999px;
    background: var(--panel-alt);
    color: var(--muted);
    border: 1px solid var(--border);
  }
  .nav-pill.live { background: var(--info-bg); color: var(--info); border-color: transparent; }
  .sidebar-footer {
    padding: 12px 14px;
    border-top: 1px solid var(--border);
    display: flex;
    flex-direction: column;
    gap: 8px;
    font-size: 12px;
  }
  .row-between { display: flex; align-items: center; justify-content: space-between; gap: 8px; }

  /* Main content */
  main.content {
    flex: 1;
    display: flex;
    flex-direction: column;
    height: 100vh;
    overflow: hidden;
  }
  header.topbar {
    height: 54px;
    flex-shrink: 0;
    background: var(--sidebar);
    border-bottom: 1px solid var(--border);
    padding: 0 22px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .topbar h1 { margin: 0; font-size: 15px; font-weight: 650; }
  .topbar-actions { display: flex; align-items: center; gap: 8px; }
  .scroll-area {
    flex: 1;
    overflow-y: auto;
    padding: 20px 24px 36px;
  }

  /* Buttons & Inputs */
  .btn {
    border: 1px solid var(--border-strong);
    background: var(--panel);
    color: var(--text);
    font: inherit;
    font-size: 12.5px;
    font-weight: 500;
    padding: 6px 11px;
    border-radius: 7px;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .btn:hover { background: var(--panel-alt); }
  .btn.primary {
    background: var(--accent);
    border-color: var(--accent);
    color: #fff;
    font-weight: 600;
  }
  .btn.primary:hover { filter: brightness(0.95); }
  .btn.danger {
    background: var(--bad-bg);
    border-color: transparent;
    color: var(--bad);
    font-weight: 600;
  }
  .btn.sm { padding: 3px 8px; font-size: 12px; }
  .btn:disabled { opacity: 0.5; cursor: not-allowed; }
  input[type="text"], input[type="number"], select {
    background: var(--panel);
    color: var(--text);
    border: 1px solid var(--border-strong);
    border-radius: 7px;
    padding: 6px 10px;
    font: inherit;
    font-size: 13px;
  }
  input[type="checkbox"] { accent-color: var(--accent); width: 16px; height: 16px; cursor: pointer; }

  /* Cards & KPIs */
  .kpis {
    display: grid;
    grid-template-columns: repeat(4, minmax(170px, 1fr));
    gap: 12px;
    margin-bottom: 18px;
  }
  @media (max-width: 1020px) { .kpis { grid-template-columns: repeat(2, 1fr); } }
  .card {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
    box-shadow: var(--shadow);
  }
  .kpi-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); }
  .kpi-val { font-size: 24px; font-weight: 700; margin-top: 4px; letter-spacing: -0.02em; }
  .kpi-sub { font-size: 12px; color: var(--muted); margin-top: 3px; }

  /* Progress / load bar */
  .bar-track {
    position: relative;
    height: 7px;
    background: var(--panel-alt);
    border: 1px solid var(--border);
    border-radius: 999px;
    overflow: hidden;
    margin-top: 7px;
  }
  .bar-fill { height: 100%; border-radius: 999px; transition: width 0.25s ease; }
  .bar-fill.ok { background: var(--ok); }
  .bar-fill.warn { background: var(--warn); }
  .bar-fill.bad { background: var(--bad); }

  /* Sections & Tables */
  .section { margin-bottom: 18px; }
  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 10px;
    gap: 10px;
  }
  .section-head h2 { margin: 0; font-size: 14px; font-weight: 650; }
  .table-wrap {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    overflow: hidden;
    box-shadow: var(--shadow);
  }
  table { width: 100%; border-collapse: collapse; }
  th, td {
    padding: 9px 12px;
    text-align: left;
    border-bottom: 1px solid var(--border);
    vertical-align: middle;
  }
  th {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
    background: var(--panel-alt);
  }
  tr:last-child td { border-bottom: 0; }
  tbody tr.clickable { cursor: pointer; }
  tbody tr.clickable:hover { background: var(--panel-alt); }
  tbody tr.selected { background: var(--accent-soft); }

  /* Badges & dots */
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 7px; vertical-align: middle; }
  .dot.on { background: var(--ok); }
  .dot.off { background: var(--bad); }
  .pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 11.5px;
    font-weight: 600;
  }
  .pill.ok { background: var(--ok-bg); color: var(--ok); }
  .pill.warn { background: var(--warn-bg); color: var(--warn); }
  .pill.bad { background: var(--bad-bg); color: var(--bad); }
  .pill.info { background: var(--info-bg); color: var(--info); }
  .pill.neutral { background: var(--panel-alt); color: var(--muted); border: 1px solid var(--border); }

  .tabs-inline { display: inline-flex; gap: 4px; background: var(--panel-alt); padding: 3px; border-radius: 8px; border: 1px solid var(--border); }
  .tab-chip {
    border: 0;
    background: transparent;
    color: var(--muted);
    font: inherit;
    font-size: 12px;
    font-weight: 500;
    padding: 4px 10px;
    border-radius: 6px;
    cursor: pointer;
  }
  .tab-chip.active { background: var(--panel); color: var(--text); font-weight: 600; box-shadow: var(--shadow); }

  /* Job detail panel */
  .job-detail {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px;
    margin-bottom: 16px;
    box-shadow: var(--shadow);
  }
  .log-box {
    background: var(--code-bg);
    color: var(--code-fg);
    border-radius: 8px;
    padding: 12px 14px;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 12px;
    line-height: 1.5;
    max-height: 360px;
    overflow: auto;
    white-space: pre-wrap;
    word-break: break-word;
    margin-top: 10px;
  }
  .meta-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
    gap: 10px;
    margin: 12px 0;
  }
  .meta-item {
    background: var(--panel-alt);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 8px 10px;
  }
  .meta-item .k { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
  .meta-item .v { font-weight: 600; margin-top: 2px; word-break: break-all; }

  /* Form grid */
  .form-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(240px, 1fr));
    gap: 14px;
  }
  @media (max-width: 820px) { .form-grid { grid-template-columns: 1fr; } }
  .field { display: flex; flex-direction: column; gap: 5px; }
  .field label { font-size: 12.5px; font-weight: 600; }
  .field .hint { font-size: 11.5px; color: var(--muted); }
  .toast {
    display: inline-flex;
    align-items: center;
    padding: 5px 10px;
    border-radius: 7px;
    font-size: 12px;
    font-weight: 600;
  }
  .toast.ok { background: var(--ok-bg); color: var(--ok); }
  .toast.bad { background: var(--bad-bg); color: var(--bad); }
  .code-block {
    background: var(--code-bg);
    color: var(--code-fg);
    border-radius: 8px;
    padding: 12px 14px;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 12px;
    overflow-x: auto;
    margin: 0;
  }
  .empty { text-align: center; padding: 28px 16px; color: var(--muted); }
</style>
</head>
<body>
  <aside class="sidebar">
    <div class="brand">
      <div class="brand-mark">CB</div>
      <div>
        <div class="brand-title">CloudBuild</div>
        <div class="brand-host" title="${escapeHtml(host)}">${escapeHtml(host)}</div>
      </div>
    </div>
    <nav class="nav" id="nav">
      <button class="nav-btn" data-tab="overview"><span>Overview</span></button>
      <button class="nav-btn" data-tab="jobs"><span>Jobs</span><span class="nav-pill" id="nav-jobs-pill">0</span></button>
      <button class="nav-btn" data-tab="nodes"><span>Nodes</span><span class="nav-pill" id="nav-nodes-pill">0</span></button>
      <button class="nav-btn" data-tab="cache"><span>Cache</span></button>
      <button class="nav-btn" data-tab="limits"><span>Limits</span></button>
      <button class="nav-btn" data-tab="mcp"><span>MCP</span><span class="nav-pill" id="nav-mcp-pill">0</span></button>
    </nav>
    <div class="sidebar-footer">
      <div class="row-between">
        <span class="muted">Live poll (3s)</span>
        <input type="checkbox" id="live-toggle" checked />
      </div>
      <div class="row-between">
        <span class="muted" id="last-sync">Syncing...</span>
        <button class="btn sm" id="theme-btn" type="button">Dark</button>
      </div>
    </div>
  </aside>

  <main class="content">
    <header class="topbar">
      <h1 id="page-title">Overview</h1>
      <div class="topbar-actions">
        <span class="pill neutral mono" id="overflow-pill">overflow: —</span>
        <button class="btn" id="refresh-btn" type="button">Refresh</button>
      </div>
    </header>
    <div class="scroll-area" id="view">
      <div class="empty">Loading live cluster telemetry...</div>
    </div>
  </main>

<script>
(() => {
  const ORIGIN = ${safeJsonForScript(origin)};
  const INITIAL_DATA = ${safeJsonForScript(initialOverview)};
  const ROUTES = {
    overview: "/",
    jobs: "/ui/jobs",
    nodes: "/ui/nodes",
    cache: "/ui/cache",
    limits: "/ui/limits",
    mcp: "/ui/mcp",
  };

  let state = {
    tab: tabFromPath(location.pathname),
    data: INITIAL_DATA,
    error: null,
    jobFilter: "all",
    selectedJobId: null,
    selectedJob: null,
    selectedJobLogs: "",
    savingConfig: false,
    configNotice: null,
    previewResult: null,
    live: true,
    limitsDirty: false,
  };

  function tabFromPath(p) {
    if (p.startsWith("/ui/jobs")) return "jobs";
    if (p.startsWith("/ui/nodes")) return "nodes";
    if (p.startsWith("/ui/cache")) return "cache";
    if (p.startsWith("/ui/limits")) return "limits";
    if (p.startsWith("/ui/mcp")) return "mcp";
    return "overview";
  }

  function esc(s) {
    return String(s ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function fmtBytes(bytes) {
    if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
    const u = ["B", "KiB", "MiB", "GiB", "TiB"];
    let v = bytes, i = 0;
    while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return (v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)) + " " + u[i];
  }

  function fmtAgo(iso) {
    if (!iso) return "—";
    const ms = Date.now() - Date.parse(iso);
    if (!Number.isFinite(ms)) return iso;
    const s = Math.max(0, Math.floor(ms / 1000));
    if (s < 60) return s + "s ago";
    const m = Math.floor(s / 60);
    if (m < 60) return m + "m ago";
    const h = Math.floor(m / 60);
    if (h < 24) return h + "h ago";
    return Math.floor(h / 24) + "d ago";
  }

  function fmtDur(ms) {
    if (!Number.isFinite(ms) || ms < 0) return "—";
    if (ms < 1000) return ms + "ms";
    return (ms / 1000).toFixed(2) + "s";
  }

  function jobBadge(status) {
    if (status === "working") return '<span class="pill info">running</span>';
    if (status === "completed") return '<span class="pill ok">completed</span>';
    if (status === "cancelled") return '<span class="pill warn">cancelled</span>';
    if (status === "failed") return '<span class="pill bad">failed</span>';
    return '<span class="pill neutral">' + esc(status || "unknown") + '</span>';
  }

  function loadClass(ratio, cfg) {
    if (ratio > (cfg?.nodeOverloadRatio ?? 1.25)) return "bad";
    if (ratio > (cfg?.clusterOverflowRatio ?? 0.85)) return "warn";
    return "ok";
  }

  function setTab(tab, push = true) {
    state.tab = tab;
    if (push && ROUTES[tab] && location.pathname !== ROUTES[tab]) {
      history.pushState({ tab }, "", ROUTES[tab]);
    }
    updateChrome();
    render();
  }

  function updateChrome() {
    document.querySelectorAll("#nav .nav-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.tab === state.tab);
    });
    const titles = {
      overview: "Overview",
      jobs: "Jobs & Builds",
      nodes: "Mesh Nodes",
      cache: "VFS & R2 Cache",
      limits: "Cluster Limits & Routing",
      mcp: "MCP Control Plane (/mcp)",
    };
    document.getElementById("page-title").textContent = titles[state.tab] || "Overview";

    if (state.data) {
      const running = (state.data.runningTaskJobs || 0) + (state.data.fleet?.activeMeshJobs || 0);
      const jobsPill = document.getElementById("nav-jobs-pill");
      jobsPill.textContent = running > 0 ? running + " live" : String((state.data.jobs || []).length);
      jobsPill.classList.toggle("live", running > 0);

      document.getElementById("nav-nodes-pill").textContent =
        (state.data.fleet?.onlineNodes ?? 0) + "/" + (state.data.fleet?.totalNodes ?? 0);
      document.getElementById("nav-mcp-pill").textContent = String((state.data.mcpTools || []).length);

      const cfg = state.data.config || {};
      const pct = Math.round((state.data.fleet?.clusterLoadRatio ?? 0) * 100);
      const ovPct = Math.round((cfg.clusterOverflowRatio ?? 0.85) * 100);
      const pill = document.getElementById("overflow-pill");
      if (!cfg.allowCloudOverflow) {
        pill.textContent = "cloud overflow: paused";
        pill.className = "pill warn mono";
      } else if (pct > ovPct) {
        pill.textContent = "load " + pct + "% > " + ovPct + "% (cloud overflow active)";
        pill.className = "pill warn mono";
      } else {
        pill.textContent = "load " + pct + "% / " + ovPct + "% overflow";
        pill.className = "pill ok mono";
      }
    }
  }

  async function refreshOverview() {
    try {
      const res = await fetch("/api/control/overview", { headers: { accept: "application/json" } });
      if (!res.ok) throw new Error("HTTP " + res.status);
      state.data = await res.json();
      state.error = null;
      document.getElementById("last-sync").textContent =
        "Updated " + new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
      updateChrome();
      if (!(state.tab === "limits" && state.limitsDirty)) {
        render();
      }
      if (state.selectedJobId && state.tab === "jobs") {
        await refreshSelectedJob(state.selectedJobId, true);
      }
    } catch (e) {
      state.error = String(e.message || e);
      render();
    }
  }

  async function refreshSelectedJob(jobId, quiet = false) {
    state.selectedJobId = jobId;
    try {
      const [jRes, lRes] = await Promise.all([
        fetch("/api/control/jobs/" + encodeURIComponent(jobId)),
        fetch("/api/control/jobs/" + encodeURIComponent(jobId) + "/logs?offset=0&limit=131072"),
      ]);
      if (jRes.ok) state.selectedJob = await jRes.json();
      if (lRes.ok) {
        const logJson = await lRes.json();
        state.selectedJobLogs = logJson.chunk ?? logJson.text ?? logJson.output ?? "";
      }
      render();
    } catch (e) {
      if (!quiet) alert("Failed to load job: " + e);
    }
  }

  async function cancelJob(jobId) {
    const res = await fetch("/api/control/jobs/" + encodeURIComponent(jobId) + "/cancel", {
      method: "POST",
    });
    if (!res.ok) {
      alert("Cancel failed (HTTP " + res.status + ")");
      return;
    }
    await refreshOverview();
    if (state.selectedJobId === jobId) {
      await refreshSelectedJob(jobId, true);
    }
  }

  function renderKpis(d) {
    const f = d.fleet || {};
    const cfg = d.config || {};
    const loadPct = Math.round((f.clusterLoadRatio ?? 0) * 100);
    const ovPct = Math.round((cfg.clusterOverflowRatio ?? 0.85) * 100);
    const barCls = loadClass(f.clusterLoadRatio ?? 0, cfg);
    const cache = d.cacheStats;
    const totalBytes = cache ? (cache.blobs || []).reduce((a, b) => a + (b.bytes || 0), 0) : 0;
    const hits = cache ? (cache.tools || []).reduce((a, t) => a + (t.hits7d || 0), 0) : 0;
    const misses = cache ? (cache.tools || []).reduce((a, t) => a + (t.misses7d || 0), 0) : 0;
    const hitRate = hits + misses > 0 ? ((hits / (hits + misses)) * 100).toFixed(1) + "%" : "—";
    const totalRunning = (d.runningTaskJobs || 0) + (f.activeMeshJobs || 0);

    return \`
      <div class="kpis">
        <div class="card">
          <div class="kpi-label">Online Fleet</div>
          <div class="kpi-val">\${f.onlineNodes ?? 0}<span class="muted" style="font-size:16px">/\${f.totalNodes ?? 0}</span></div>
          <div class="kpi-sub">\${f.totalCores ?? 0} cores · \${Math.round((f.totalRamMb ?? 0) / 1024)} GiB RAM</div>
        </div>
        <div class="card">
          <div class="kpi-label">Cluster CPU Load</div>
          <div class="kpi-val">\${loadPct}%</div>
          <div class="bar-track"><div class="bar-fill \${barCls}" style="width:\${Math.min(100, loadPct)}%"></div></div>
          <div class="kpi-sub">Cloud overflow at \${ovPct}% (\${cfg.allowCloudOverflow ? "enabled" : "paused"})</div>
        </div>
        <div class="card">
          <div class="kpi-label">Running Jobs</div>
          <div class="kpi-val">\${totalRunning}</div>
          <div class="kpi-sub">\${d.runningTaskJobs ?? 0} tasks · \${f.activeMeshJobs ?? 0} mesh · \${f.activeCloudSessions ?? 0} cloud</div>
        </div>
        <div class="card">
          <div class="kpi-label">Cache Hit Rate (7d)</div>
          <div class="kpi-val">\${hitRate}</div>
          <div class="kpi-sub">\${fmtBytes(totalBytes)} stored in R2</div>
        </div>
      </div>\`;
  }

  function renderNodesTable(nodes, cfg) {
    if (!nodes || nodes.length === 0) {
      return '<div class="table-wrap"><div class="empty">No mesh peers registered yet. Run <code>cloudbuild daemon install</code> on a build host.</div></div>';
    }
    const rows = nodes.map((n) => {
      const cap = n.capabilities || {};
      const tel = n.telemetry || {};
      const cores = Math.max(1, cap.cpu_cores || 1);
      const load = Math.max(0, tel.load_avg_1m || 0);
      const ratio = load / cores;
      const pct = Math.round(ratio * 100);
      const cls = loadClass(ratio, cfg);
      const ramGb = Math.round((cap.total_memory_mb || 0) / 1024);
      const roles = (cap.roles && cap.roles.length ? cap.roles : ["compute"]).join(", ");
      const tags = (cap.tags || []).slice(0, 6).join(", ");
      return \`<tr>
        <td>
          <span class="dot \${n.online ? "on" : "off"}"></span>
          <strong>\${esc(n.node_id)}</strong>
          \${cap.direct_url ? '<div class="mono muted" style="font-size:11px;margin-left:15px">' + esc(cap.direct_url) + '</div>' : ""}
        </td>
        <td class="mono">\${esc(cap.os || "?")}/\${esc(cap.arch || "?")}</td>
        <td class="mono">\${cap.cpu_cores || 0}c / \${ramGb}G</td>
        <td style="min-width:130px">
          <div class="row-between mono"><span>\${n.online ? pct + "%" : "—"}</span><span class="muted">\${n.online ? load.toFixed(1) : ""}</span></div>
          \${n.online ? '<div class="bar-track"><div class="bar-fill ' + cls + '" style="width:' + Math.min(100, pct) + '%"></div></div>' : ""}
        </td>
        <td class="mono">\${n.online ? (tel.active_jobs || 0) + "/" + (cap.max_concurrency || 0) : "—"}</td>
        <td class="mono muted">\${esc(roles)}</td>
        <td class="mono muted" style="max-width:200px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="\${esc((cap.tags || []).join(', '))}">\${esc(tags || "—")}</td>
        <td><span class="pill \${n.online ? "ok" : "bad"}">\${n.online ? "online" : "offline"}</span></td>
      </tr>\`;
    }).join("");
    return \`<div class="table-wrap"><table>
      <thead><tr><th>Node</th><th>Platform</th><th>Capacity</th><th>CPU Load</th><th>Slots</th><th>Roles</th><th>Tags</th><th>Status</th></tr></thead>
      <tbody>\${rows}</tbody>
    </table></div>\`;
  }

  function renderJobDetailPanel() {
    const j = state.selectedJob;
    if (!j) return "";
    const cmd = Array.isArray(j.command) ? j.command.join(" ") : (j.command || "—");
    const artifacts = Array.isArray(j.artifacts) ? j.artifacts : [];
    const artHtml = artifacts.length
      ? '<div style="margin-top:12px"><div class="kpi-label" style="margin-bottom:6px">Output Artifacts</div>' +
        artifacts.map((a) => \`<div class="row-between" style="padding:4px 0;border-bottom:1px solid var(--border)">
          <span class="mono">\${esc(a.path)} <span class="muted">(\${fmtBytes(a.size)})</span></span>
          \${a.download_url ? '<a class="btn sm" href="' + esc(a.download_url) + '" target="_blank">Download</a>' : ""}
        </div>\`).join("") + "</div>"
      : "";

    return \`<div class="job-detail">
      <div class="row-between">
        <div style="display:flex;align-items:center;gap:10px">
          <strong>Job <span class="mono">\${esc(j.job_id)}</span></strong>
          \${jobBadge(j.status)}
        </div>
        <div style="display:flex;gap:8px">
          \${j.status === "working" ? '<button class="btn danger sm" data-cancel="' + esc(j.job_id) + '">Cancel Job</button>' : ""}
          <button class="btn sm" id="close-job-detail">Close</button>
        </div>
      </div>
      <div class="meta-grid">
        <div class="meta-item"><div class="k">Command</div><div class="v mono">\${esc(cmd)}</div></div>
        <div class="meta-item"><div class="k">Routed To</div><div class="v mono">\${esc(j.routed_to || "pending")}</div></div>
        <div class="meta-item"><div class="k">Exit Code</div><div class="v mono">\${j.exit_code !== undefined && j.exit_code !== null ? j.exit_code : "—"}</div></div>
        <div class="meta-item"><div class="k">Duration</div><div class="v mono">\${j.duration_ms !== undefined ? fmtDur(j.duration_ms) : "—"}</div></div>
        <div class="meta-item"><div class="k">Started</div><div class="v">\${fmtAgo(j.created_at)}</div></div>
      </div>
      \${j.status_message ? '<div class="muted" style="font-size:12.5px">' + esc(j.status_message) + '</div>' : ""}
      <div class="log-box" id="job-log-box">\${esc(state.selectedJobLogs || "(no output captured yet)")}</div>
      \${artHtml}
    </div>\`;
  }

  function renderJobsTable(jobs, showFilter = true) {
    const filtered = (jobs || []).filter((j) => {
      if (state.jobFilter === "running") return j.status === "working";
      if (state.jobFilter === "completed") return j.status === "completed";
      if (state.jobFilter === "failed") return j.status === "failed" || j.status === "cancelled";
      return true;
    });

    const filterBar = showFilter ? \`
      <div class="tabs-inline">
        <button class="tab-chip \${state.jobFilter === "all" ? "active" : ""}" data-jfilter="all">All (\${(jobs || []).length})</button>
        <button class="tab-chip \${state.jobFilter === "running" ? "active" : ""}" data-jfilter="running">Running</button>
        <button class="tab-chip \${state.jobFilter === "completed" ? "active" : ""}" data-jfilter="completed">Completed</button>
        <button class="tab-chip \${state.jobFilter === "failed" ? "active" : ""}" data-jfilter="failed">Failed / Cancelled</button>
      </div>\` : "";

    const body = filtered.length === 0
      ? '<tr><td colspan="7" class="empty">No jobs matching filter. Submit one via <code>/mcp</code> (<code>cloudbuild_run</code>) or <code>POST /jobs</code>.</td></tr>'
      : filtered.map((j) => {
          const cmd = Array.isArray(j.command) ? j.command.join(" ") : (j.command || "—");
          const sel = state.selectedJobId === j.job_id ? "selected" : "";
          return \`<tr class="clickable \${sel}" data-job-id="\${esc(j.job_id)}">
            <td class="mono"><strong>\${esc(j.job_id.slice(0, 12))}</strong></td>
            <td class="mono" style="max-width:280px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="\${esc(cmd)}">\${esc(cmd)}</td>
            <td class="mono">\${esc(j.routed_to || "—")}</td>
            <td>\${jobBadge(j.status)}</td>
            <td class="mono">\${j.exit_code !== undefined && j.exit_code !== null ? j.exit_code : "—"}</td>
            <td class="mono">\${j.duration_ms !== undefined ? fmtDur(j.duration_ms) : "—"}</td>
            <td class="row-between">
              <span class="muted">\${fmtAgo(j.created_at)}</span>
              \${j.status === "working" ? '<button class="btn danger sm" data-cancel="' + esc(j.job_id) + '">Cancel</button>' : ""}
            </td>
          </tr>\`;
        }).join("");

    return \`
      <div class="section">
        <div class="section-head">
          <h2>Remote Jobs (/jobs & /mcp)</h2>
          \${filterBar}
        </div>
        <div class="table-wrap"><table>
          <thead><tr><th>Job ID</th><th>Command</th><th>Routed To</th><th>Status</th><th>Exit</th><th>Duration</th><th>Started</th></tr></thead>
          <tbody>\${body}</tbody>
        </table></div>
      </div>\`;
  }

  function renderBuildsTable(builds) {
    const rows = (builds || []).length === 0
      ? '<tr><td colspan="5" class="empty">No streaming build sessions recorded in KeystoneDB yet.</td></tr>'
      : builds.map((b) => \`<tr>
          <td class="mono"><strong>\${esc(b.workspaceId)}</strong></td>
          <td class="mono">\${esc(b.routedTo || b.instance || "—")}</td>
          <td class="mono muted">\${esc(b.imageName || "—")}</td>
          <td>\${b.coldStart ? '<span class="pill warn">cold</span>' : '<span class="pill ok">warm</span>'}</td>
          <td class="muted">\${fmtAgo(b.startedAt)}</td>
        </tr>\`).join("");
    return \`<div class="section">
      <div class="section-head"><h2>Recent Streaming Build Sessions (CLI / Mesh)</h2></div>
      <div class="table-wrap"><table>
        <thead><tr><th>Workspace</th><th>Target</th><th>Image</th><th>Start</th><th>Time</th></tr></thead>
        <tbody>\${rows}</tbody>
      </table></div>
    </div>\`;
  }

  function renderCacheView(cache) {
    if (!cache) {
      return '<div class="card"><div class="empty">CacheLedger stats unavailable.</div></div>';
    }
    const bucketRows = (cache.blobs || []).map((b) => \`<tr>
      <td class="mono"><strong>\${esc(b.bucket)}</strong></td>
      <td class="mono">\${(b.count || 0).toLocaleString()}</td>
      <td class="mono">\${fmtBytes(b.bytes || 0)}</td>
    </tr>\`).join("") || '<tr><td colspan="3" class="empty">No cached blobs yet.</td></tr>';

    const toolRows = (cache.tools || []).map((t) => {
      const tot = (t.hits7d || 0) + (t.misses7d || 0);
      const rate = tot > 0 ? ((t.hits7d / tot) * 100).toFixed(1) + "%" : "—";
      return \`<tr>
        <td class="mono"><strong>\${esc(t.tool)}</strong></td>
        <td class="mono">\${t.trees || 0}</td>
        <td class="mono">\${t.hits7d || 0} / \${t.misses7d || 0}</td>
        <td class="mono">\${rate}</td>
      </tr>\`;
    }).join("") || '<tr><td colspan="4" class="empty">No VFS trees published yet.</td></tr>';

    return \`
      <div class="section">
        <div class="section-head"><h2>R2 Blob Storage by Bucket</h2></div>
        <div class="table-wrap"><table>
          <thead><tr><th>Bucket</th><th>Blobs</th><th>Size</th></tr></thead>
          <tbody>\${bucketRows}</tbody>
        </table></div>
      </div>
      <div class="section">
        <div class="section-head"><h2>VFS Trees & 7-Day Hit Rate</h2></div>
        <div class="table-wrap"><table>
          <thead><tr><th>Tool</th><th>Trees</th><th>Hits / Misses (7d)</th><th>Hit Rate</th></tr></thead>
          <tbody>\${toolRows}</tbody>
        </table></div>
      </div>\`;
  }

  function renderLimitsView(cfg) {
    const notice = state.configNotice
      ? \`<span class="toast \${state.configNotice.ok ? "ok" : "bad"}">\${esc(state.configNotice.text)}</span>\`
      : "";
    return \`
      <div class="section">
        <div class="card">
          <div class="section-head" style="margin-bottom:14px">
            <div>
              <h2>Live Cluster Routing & Safety Limits</h2>
              <div class="muted" style="font-size:12px">Stored in KeystoneDB · Applied immediately to mesh routing, cloud overflow, and job watchdogs.</div>
            </div>
            \${notice}
          </div>
          <form id="limits-form">
            <div class="form-grid">
              <div class="field">
                <label for="cfg-overflow">Cluster Cloud Overflow Threshold (%)</label>
                <input id="cfg-overflow" type="number" min="50" max="150" step="1" value="\${Math.round((cfg.clusterOverflowRatio ?? 0.85) * 100)}" />
                <div class="hint">When aggregate mesh CPU load exceeds this %, cloud-compatible jobs burst to Cloudflare Containers (default 85%).</div>
              </div>
              <div class="field">
                <label for="cfg-overload">Per-Node Overload Threshold (%)</label>
                <input id="cfg-overload" type="number" min="80" max="400" step="5" value="\${Math.round((cfg.nodeOverloadRatio ?? 1.25) * 100)}" />
                <div class="hint">Peers above this load/cores ratio are soft-excluded while healthy peers exist (default 125%).</div>
              </div>
              <div class="field">
                <label for="cfg-warm">Warm Cache Cutoff (%)</label>
                <input id="cfg-warm" type="number" min="0" max="100" step="5" value="\${Math.round((cfg.warmMaxLoadRatio ?? 0.8) * 100)}" />
                <div class="hint">Warm workspace affinity bonus only applies below this host load % (default 80%).</div>
              </div>
              <div class="field">
                <label for="cfg-max-cloud">Max Concurrent Cloud Containers</label>
                <input id="cfg-max-cloud" type="number" min="1" max="256" step="1" placeholder="Unlimited" value="\${cfg.maxCloudContainers ?? ""}" />
                <div class="hint">Leave blank for unlimited elastic burst, or set a hard cap (1–256).</div>
              </div>
              <div class="field">
                <label for="cfg-timeout">Max Job Timeout (seconds)</label>
                <input id="cfg-timeout" type="number" min="30" max="14400" step="30" value="\${cfg.maxJobTimeoutSecs ?? 1800}" />
                <div class="hint">Hard watchdog timeout for remote /jobs and /mcp runs (default 1800s / 30m).</div>
              </div>
              <div class="field">
                <label for="cfg-image">Default Cloud Container Image</label>
                <select id="cfg-image">
                  <option value="rust-stable" \${cfg.defaultCloudImage === "rust-stable" ? "selected" : ""}>rust-stable</option>
                  <option value="bun-vite" \${cfg.defaultCloudImage === "bun-vite" ? "selected" : ""}>bun-vite</option>
                </select>
                <div class="hint">Container image used when cloud jobs omit an explicit image.</div>
              </div>
            </div>
            <div class="row-between" style="margin-top:16px;padding-top:14px;border-top:1px solid var(--border)">
              <label style="display:flex;align-items:center;gap:8px;font-weight:600;cursor:pointer">
                <input type="checkbox" id="cfg-allow-overflow" \${cfg.allowCloudOverflow !== false ? "checked" : ""} />
                Allow elastic Cloudflare Container overflow
              </label>
              <div style="display:flex;gap:8px">
                <button class="btn" type="button" id="cfg-reset-btn">Reset Defaults</button>
                <button class="btn primary" type="submit" \${state.savingConfig ? "disabled" : ""}>\${state.savingConfig ? "Saving..." : "Save Limits"}</button>
              </div>
            </div>
          </form>
        </div>
      </div>

      <div class="section">
        <div class="card">
          <div class="section-head">
            <h2>Live Route Previewer</h2>
          </div>
          <form id="preview-form" style="display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end">
            <div class="field" style="min-width:130px">
              <label>OS</label>
              <select id="pv-os">
                <option value="">Any</option>
                <option value="linux">linux</option>
                <option value="macos">macos</option>
                <option value="windows">windows</option>
              </select>
            </div>
            <div class="field" style="min-width:130px">
              <label>Arch</label>
              <select id="pv-arch">
                <option value="">Any</option>
                <option value="x86_64">x86_64</option>
                <option value="aarch64">aarch64</option>
              </select>
            </div>
            <div class="field" style="min-width:180px">
              <label>Require Tags (csv)</label>
              <input id="pv-tags" type="text" placeholder="e.g. docker, xcode" />
            </div>
            <div class="field" style="min-width:130px">
              <label>Fallback</label>
              <select id="pv-fallback">
                <option value="container">container</option>
                <option value="none">none</option>
              </select>
            </div>
            <button class="btn primary" type="submit">Test Route</button>
          </form>
          \${state.previewResult ? '<pre class="code-block" style="margin-top:12px">' + esc(JSON.stringify(state.previewResult, null, 2)) + '</pre>' : ""}
        </div>
      </div>\`;
  }

  function renderMcpView(tools) {
    const mcpUrl = ORIGIN + "/mcp";
    const snippet = JSON.stringify({
      mcpServers: {
        cloudbuild: {
          url: mcpUrl,
          headers: { Authorization: "Bearer <CLOUDBUILD_TOKEN>" },
        },
      },
    }, null, 2);
    const rows = (tools || []).map((t) => \`<tr>
      <td class="mono"><strong>\${esc(t.name)}</strong></td>
      <td class="muted">\${esc(t.description)}</td>
    </tr>\`).join("");

    return \`
      <div class="section">
        <div class="card">
          <div class="section-head">
            <div>
              <h2>Remote Streamable HTTP MCP Endpoint</h2>
              <div class="muted" style="font-size:12px">JSON-RPC 2.0 (MCP 2025-03-26) · Supports io.modelcontextprotocol/files & io.modelcontextprotocol/tasks</div>
            </div>
            <button class="btn primary" type="button" id="copy-mcp-url">Copy /mcp URL</button>
          </div>
          <div class="mono" style="padding:10px 12px;background:var(--panel-alt);border:1px solid var(--border);border-radius:8px;margin-bottom:12px">\${esc(mcpUrl)}</div>
          <pre class="code-block">\${esc(snippet)}</pre>
        </div>
      </div>
      <div class="section">
        <div class="section-head"><h2>Exposed MCP Tools (\${(tools || []).length})</h2></div>
        <div class="table-wrap"><table>
          <thead><tr><th>Tool</th><th>Description</th></tr></thead>
          <tbody>\${rows}</tbody>
        </table></div>
      </div>\`;
  }

  function bindHandlers() {
    document.querySelectorAll("[data-jfilter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.jobFilter = btn.dataset.jfilter;
        render();
      });
    });

    document.querySelectorAll("tr[data-job-id]").forEach((tr) => {
      tr.addEventListener("click", (e) => {
        if (e.target.closest("button[data-cancel]")) return;
        const id = tr.dataset.jobId;
        if (state.tab !== "jobs") setTab("jobs");
        refreshSelectedJob(id);
      });
    });

    document.querySelectorAll("button[data-cancel]").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        cancelJob(btn.dataset.cancel);
      });
    });

    const closeBtn = document.getElementById("close-job-detail");
    if (closeBtn) {
      closeBtn.addEventListener("click", () => {
        state.selectedJobId = null;
        state.selectedJob = null;
        state.selectedJobLogs = "";
        render();
      });
    }

    const limitsForm = document.getElementById("limits-form");
    if (limitsForm) {
      limitsForm.addEventListener("input", () => { state.limitsDirty = true; });
      limitsForm.addEventListener("submit", async (e) => {
        e.preventDefault();
        state.savingConfig = true;
        state.configNotice = null;
        render();
        const maxCloudVal = document.getElementById("cfg-max-cloud").value.trim();
        const payload = {
          clusterOverflowRatio: Number(document.getElementById("cfg-overflow").value) / 100,
          nodeOverloadRatio: Number(document.getElementById("cfg-overload").value) / 100,
          warmMaxLoadRatio: Number(document.getElementById("cfg-warm").value) / 100,
          maxCloudContainers: maxCloudVal === "" ? null : Number(maxCloudVal),
          maxJobTimeoutSecs: Number(document.getElementById("cfg-timeout").value),
          defaultCloudImage: document.getElementById("cfg-image").value,
          allowCloudOverflow: document.getElementById("cfg-allow-overflow").checked,
        };
        try {
          const res = await fetch("/api/control/config", {
            method: "PUT",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(payload),
          });
          if (!res.ok) throw new Error("HTTP " + res.status);
          const json = await res.json();
          if (state.data) state.data.config = json.config;
          state.limitsDirty = false;
          state.configNotice = { ok: true, text: "Saved live to KeystoneDB" };
        } catch (err) {
          state.configNotice = { ok: false, text: "Save failed: " + err.message };
        } finally {
          state.savingConfig = false;
          updateChrome();
          render();
        }
      });
    }

    const resetBtn = document.getElementById("cfg-reset-btn");
    if (resetBtn) {
      resetBtn.addEventListener("click", async () => {
        const res = await fetch("/api/control/config", {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            clusterOverflowRatio: 0.85,
            nodeOverloadRatio: 1.25,
            warmMaxLoadRatio: 0.8,
            allowCloudOverflow: true,
            maxCloudContainers: null,
            maxJobTimeoutSecs: 1800,
            defaultCloudImage: "rust-stable",
          }),
        });
        if (res.ok) {
          const json = await res.json();
          if (state.data) state.data.config = json.config;
          state.limitsDirty = false;
          state.configNotice = { ok: true, text: "Reset to defaults" };
          updateChrome();
          render();
        }
      });
    }

    const previewForm = document.getElementById("preview-form");
    if (previewForm) {
      previewForm.addEventListener("submit", async (e) => {
        e.preventDefault();
        const os = document.getElementById("pv-os").value || undefined;
        const arch = document.getElementById("pv-arch").value || undefined;
        const tags = document.getElementById("pv-tags").value
          .split(",").map((s) => s.trim()).filter(Boolean);
        const fallback = document.getElementById("pv-fallback").value;
        const res = await fetch("/api/control/route-preview", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            ...(os ? { os } : {}),
            ...(arch ? { arch } : {}),
            ...(tags.length ? { require_tags: tags } : {}),
            fallback,
          }),
        });
        state.previewResult = await res.json();
        render();
      });
    }

    const copyBtn = document.getElementById("copy-mcp-url");
    if (copyBtn) {
      copyBtn.addEventListener("click", async () => {
        await navigator.clipboard?.writeText(ORIGIN + "/mcp");
        copyBtn.textContent = "Copied!";
        setTimeout(() => { copyBtn.textContent = "Copy /mcp URL"; }, 1400);
      });
    }
  }

  function render() {
    const el = document.getElementById("view");
    if (state.error && !state.data) {
      el.innerHTML = '<div class="card"><div class="empty">Failed to load control plane: ' + esc(state.error) + '</div></div>';
      return;
    }
    if (!state.data) return;
    const d = state.data;

    if (state.tab === "overview") {
      el.innerHTML =
        renderKpis(d) +
        '<div class="section"><div class="section-head"><h2>Build Mesh Fleet</h2><button class="btn sm" id="goto-nodes">All Nodes</button></div>' +
        renderNodesTable(d.nodes, d.config) +
        "</div>" +
        renderJobsTable((d.jobs || []).slice(0, 10), false) +
        renderBuildsTable((d.builds || []).slice(0, 8));
      document.getElementById("goto-nodes")?.addEventListener("click", () => setTab("nodes"));
    } else if (state.tab === "jobs") {
      el.innerHTML =
        renderJobDetailPanel() +
        renderJobsTable(d.jobs || [], true) +
        renderBuildsTable(d.builds || []);
    } else if (state.tab === "nodes") {
      const containers = d.containers || [];
      const cRows = containers.map((c) => \`<tr>
        <td class="mono"><strong>\${esc(c.workspaceId || "—")}</strong></td>
        <td class="mono">\${esc(c.instanceId || "—")}</td>
        <td class="mono">\${c.activeSessions ?? 0}</td>
        <td class="mono">\${c.totalJobs ?? 0}</td>
        <td class="muted">\${fmtAgo(c.lastSeenAt)}</td>
      </tr>\`).join("") || '<tr><td colspan="5" class="empty">No warm Cloudflare Containers active.</td></tr>';
      el.innerHTML =
        '<div class="section"><div class="section-head"><h2>Self-Hosted Mesh Peers</h2></div>' +
        renderNodesTable(d.nodes, d.config) +
        '</div><div class="section"><div class="section-head"><h2>Elastic Cloudflare Containers</h2></div>' +
        '<div class="table-wrap"><table><thead><tr><th>Workspace</th><th>Instance</th><th>Active</th><th>Total Jobs</th><th>Last Seen</th></tr></thead><tbody>' +
        cRows + "</tbody></table></div></div>";
    } else if (state.tab === "cache") {
      el.innerHTML = renderCacheView(d.cacheStats);
    } else if (state.tab === "limits") {
      el.innerHTML = renderLimitsView(d.config || {});
    } else if (state.tab === "mcp") {
      el.innerHTML = renderMcpView(d.mcpTools || []);
    }

    bindHandlers();
  }

  // Wire persistent sidebar & chrome controls.
  document.querySelectorAll("#nav .nav-btn").forEach((b) => {
    b.addEventListener("click", () => setTab(b.dataset.tab));
  });
  document.getElementById("refresh-btn").addEventListener("click", () => refreshOverview());
  document.getElementById("live-toggle").addEventListener("change", (e) => {
    state.live = e.target.checked;
  });

  const themeBtn = document.getElementById("theme-btn");
  function applyTheme(dark) {
    document.documentElement.classList.toggle("dark", dark);
    themeBtn.textContent = dark ? "Light" : "Dark";
    try { localStorage.setItem("cb-theme", dark ? "dark" : "light"); } catch {}
  }
  applyTheme(localStorage.getItem("cb-theme") === "dark");
  themeBtn.addEventListener("click", () => {
    applyTheme(!document.documentElement.classList.contains("dark"));
  });

  window.addEventListener("popstate", () => {
    state.tab = tabFromPath(location.pathname);
    updateChrome();
    render();
  });

  updateChrome();
  render();
  setInterval(() => {
    if (state.live && document.visibilityState === "visible") {
      refreshOverview();
    }
  }, 3000);
})();
</script>
</body>
</html>`;

  return new Response(html, {
    status: 200,
    headers: {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store",
    },
  });
}
