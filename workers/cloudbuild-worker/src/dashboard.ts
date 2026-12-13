// Live single-page Web Dashboard served on `GET /` combining:
// 1. Build Mesh Fleet (live nodes, roles, load, cores/RAM from MeshHub)
// 2. VFS Cache Ledger (R2 storage, cached trees, 7d hit rate, GC history from CacheLedger)

import type { WorkerEnv } from "./build-box.ts";
import type { LedgerStats } from "./vfs-stats.ts";

interface FleetNodeSummary {
  id: string;
  hostname?: string;
  os?: string;
  arch?: string;
  status: string;
  cpu_cores?: number;
  memory_mb?: number;
  active_jobs?: number;
  max_concurrency?: number;
  roles?: string[];
  direct_url?: string;
  storage_max_bytes?: number;
}

function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function fmtBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = bytes;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
}

export async function renderDashboardResponse(
  request: Request,
  env: WorkerEnv,
): Promise<Response> {
  const host = new URL(request.url).hostname;

  const [nodes, stats] = await Promise.all([
    fetchFleetNodes(env),
    fetchLedgerStats(env),
  ]);

  const totalBlobs = stats ? stats.blobs.reduce((acc, b) => acc + b.count, 0) : 0;
  const totalBytes = stats ? stats.blobs.reduce((acc, b) => acc + b.bytes, 0) : 0;
  const hits7d = stats ? stats.tools.reduce((acc, t) => acc + t.hits7d, 0) : 0;
  const misses7d = stats ? stats.tools.reduce((acc, t) => acc + t.misses7d, 0) : 0;
  const hitRate =
    hits7d + misses7d > 0 ? `${((hits7d / (hits7d + misses7d)) * 100).toFixed(1)}%` : "—";
  const onlineNodes = nodes.filter((n) => n.status === "online");
  const totalCores = onlineNodes.reduce((acc, n) => acc + (n.cpu_cores ?? 0), 0);
  const totalRamGb = onlineNodes.reduce((acc, n) => acc + Math.round((n.memory_mb ?? 0) / 1024), 0);
  const activeJobs = onlineNodes.reduce((acc, n) => acc + (n.active_jobs ?? 0), 0);

  const fleetRows = nodes
    .map((n) => {
      const online = n.status === "online";
      const roles = (n.roles ?? []).join(", ") || "compute";
      const ramGb = Math.round((n.memory_mb ?? 0) / 1024);
      return `<tr>
        <td><span class="dot ${online ? "on" : "off"}"></span><strong>${escapeHtml(n.id)}</strong></td>
        <td class="mono">${escapeHtml(n.os ?? "?")}/${escapeHtml(n.arch ?? "?")}</td>
        <td class="mono">${n.cpu_cores ?? 0}c / ${ramGb}G</td>
        <td class="mono">${online ? `${n.active_jobs ?? 0}/${n.max_concurrency ?? 0}` : "—"}</td>
        <td class="mono muted">${escapeHtml(roles)}</td>
        <td><span class="pill ${online ? "ok" : "bad"}">${escapeHtml(n.status)}</span></td>
      </tr>`;
    })
    .join("");

  const treeRows = (stats?.trees ?? [])
    .slice(0, 50)
    .map(
      (t) => `<tr>
        <td class="mono">${escapeHtml(t.name)}</td>
        <td><span class="pill">${escapeHtml(t.tool)}</span></td>
        <td class="mono">${fmtBytes(t.bytes)}</td>
        <td class="mono">${t.blobs.toLocaleString()}</td>
        <td class="mono">${t.hits.toLocaleString()}</td>
        <td class="mono muted">${new Date(t.lastUsedAt).toISOString().slice(0, 16).replace("T", " ")}</td>
      </tr>`,
    )
    .join("");

  const html = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>cloudbuild · ${escapeHtml(host)}</title>
  <style>
    :root {
      --bg: #0b0d12; --card: #121620; --border: #232a3a;
      --fg: #e7ecf5; --muted: #8b95a7; --accent: #f97316;
      --ok: #22c55e; --bad: #ef4444;
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--fg); line-height: 1.5; }
    .wrap { max-width: 1120px; margin: 0 auto; padding: 24px 18px 48px; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 22px; border-bottom: 1px solid var(--border); padding-bottom: 14px; }
    h1 { margin: 0; font-size: 20px; letter-spacing: -0.02em; }
    h1 span { color: var(--accent); }
    h2 { font-size: 14px; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted); margin: 24px 0 10px; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 13px; }
    .muted { color: var(--muted); }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; }
    .k { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.06em; }
    .v { font-size: 24px; font-weight: 700; margin-top: 4px; font-variant-numeric: tabular-nums; }
    .sub { font-size: 12px; color: var(--muted); margin-top: 2px; }
    table { width: 100%; border-collapse: collapse; background: var(--card); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
    th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); font-size: 13px; }
    th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; }
    tr:last-child td { border-bottom: none; }
    .dot { display: inline-block; width: 8px; height: 8px; border-radius: 99px; margin-right: 8px; }
    .dot.on { background: var(--ok); box-shadow: 0 0 8px var(--ok); }
    .dot.off { background: var(--bad); }
    .pill { display: inline-block; padding: 2px 8px; border-radius: 99px; font-size: 11px; font-weight: 600; background: #1e2636; color: var(--fg); }
    .pill.ok { background: rgba(34,197,94,0.16); color: #4ade80; }
    .pill.bad { background: rgba(239,68,68,0.16); color: #f87171; }
    .btn { background: #1b2230; color: var(--fg); border: 1px solid var(--border); border-radius: 8px; padding: 7px 12px; font-size: 12px; cursor: pointer; font-weight: 600; }
    .btn:hover { border-color: var(--accent); color: var(--accent); }
    .actions { display: flex; gap: 8px; align-items: center; }
    .empty { padding: 20px; text-align: center; color: var(--muted); font-size: 13px; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1><span>cloudbuild</span> · ${escapeHtml(host)}</h1>
        <div class="mono muted">Build Mesh &amp; Lazy VFS Cache Ledger</div>
      </div>
      <div class="actions">
        <button class="btn" id="collect-btn">Run GC Collect</button>
        <button class="btn" onclick="location.reload()">Refresh</button>
      </div>
    </header>

    <div class="grid">
      <div class="card"><div class="k">Online Fleet</div><div class="v">${onlineNodes.length} / ${nodes.length}</div><div class="sub">${totalCores} cores · ${totalRamGb} GiB RAM</div></div>
      <div class="card"><div class="k">Active Jobs</div><div class="v">${activeJobs}</div><div class="sub">Direct LAN + Hub mesh</div></div>
      <div class="card"><div class="k">VFS R2 Storage</div><div class="v">${fmtBytes(totalBytes)}</div><div class="sub">${totalBlobs.toLocaleString()} content-addressed blobs</div></div>
      <div class="card"><div class="k">Cached Trees</div><div class="v">${stats?.trees.length ?? 0}</div><div class="sub">7d hit rate: ${hitRate}</div></div>
    </div>

    <h2>Build Mesh Fleet</h2>
    <table>
      <thead><tr><th>Node</th><th>Target</th><th>Capacity</th><th>Jobs</th><th>Roles</th><th>Status</th></tr></thead>
      <tbody>${fleetRows || '<tr><td colspan="6" class="empty">No mesh nodes registered yet</td></tr>'}</tbody>
    </table>

    <h2>VFS Cached Trees (CCFS0003)</h2>
    <table>
      <thead><tr><th>Tree Name</th><th>Tool</th><th>Size</th><th>Blobs</th><th>Hits</th><th>Last Used (UTC)</th></tr></thead>
      <tbody>${treeRows || '<tr><td colspan="6" class="empty">No VFS trees published yet — run <code>cloudbuild mount</code> or <code>cloudbuild cache push</code></td></tr>'}</tbody>
    </table>
  </div>
  <script>
    document.getElementById("collect-btn")?.addEventListener("click", async (e) => {
      const btn = e.currentTarget;
      btn.disabled = true;
      btn.textContent = "Collecting…";
      try {
        const r = await fetch("/api/admin/collect", { method: "POST", headers: { "x-cloudbuild-request": "1" } });
        const data = await r.json();
        btn.textContent = data ? ("Freed " + (data.bytesFreed || 0) + " B") : "Idle";
      } catch {
        btn.textContent = "Failed";
      } finally {
        setTimeout(() => location.reload(), 1200);
      }
    });
  </script>
</body>
</html>`;

  return new Response(html, {
    status: 200,
    headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" },
  });
}

async function fetchFleetNodes(env: WorkerEnv): Promise<FleetNodeSummary[]> {
  if (!env.MESH_HUB) return [];
  try {
    const hub = env.MESH_HUB.getByName("global");
    const res = await hub.fetch("http://mesh/internal/nodes");
    if (!res.ok) return [];
    const data = (await res.json()) as { nodes?: FleetNodeSummary[] };
    return data.nodes ?? [];
  } catch {
    return [];
  }
}

async function fetchLedgerStats(env: WorkerEnv): Promise<LedgerStats | null> {
  if (!env.CACHE_LEDGER) return null;
  try {
    return await env.CACHE_LEDGER.getByName("ledger").stats();
  } catch {
    return null;
  }
}
