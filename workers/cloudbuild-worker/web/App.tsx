import {
  Badge,
  Banner,
  Button,
  ClipboardText,
  Empty,
  Input,
  RefreshButton,
  Switch,
} from "@cloudflare/kumo";
import {
  DatabaseIcon,
  FloppyDiskIcon,
  HardDrivesIcon,
  ListIcon,
  MoonIcon,
  PlayIcon,
  PlugsConnectedIcon,
  SidebarSimpleIcon,
  SlidersHorizontalIcon,
  SunIcon,
  TerminalWindowIcon,
  WarningCircleIcon,
  XIcon,
} from "@phosphor-icons/react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { CloudBuildMark } from "./CloudBuildMark.tsx";
import {
  formatAgo,
  formatBytes,
  formatDuration,
  JobDetail,
  JobStatusIcon,
} from "./JobDetail.tsx";
import type { ClusterConfig, JobRecord, OverviewResponse } from "./types.ts";

type NavSection = "jobs" | "nodes" | "cache" | "settings" | "mcp";
type JobFilter = "all" | "running" | "completed" | "failed";

const SECTION_TITLE: Record<NavSection, string> = {
  jobs: "Jobs",
  nodes: "Nodes",
  cache: "Cache",
  settings: "Settings",
  mcp: "MCP",
};

const SECTION_PATH: Record<NavSection, string> = {
  jobs: "/",
  nodes: "/ui/nodes",
  cache: "/ui/cache",
  settings: "/ui/settings",
  mcp: "/ui/mcp",
};

function parseRoute(pathname: string): { tab: NavSection; jobId: string | null } {
  if (pathname === "/nodes" || pathname === "/ui/nodes") return { tab: "nodes", jobId: null };
  if (pathname === "/cache" || pathname === "/ui/cache") return { tab: "cache", jobId: null };
  if (
    pathname === "/settings" ||
    pathname === "/ui/settings" ||
    pathname === "/limits" ||
    pathname === "/ui/limits"
  ) {
    return { tab: "settings", jobId: null };
  }
  if (pathname === "/mcp-info" || pathname === "/ui/mcp" || pathname === "/ui/mcp-info") {
    return { tab: "mcp", jobId: null };
  }
  const jobMatch = pathname.match(/^\/(?:ui\/)?jobs\/([^/]+)$/);
  if (jobMatch && jobMatch[1]) {
    return { tab: "jobs", jobId: decodeURIComponent(jobMatch[1]) };
  }
  return { tab: "jobs", jobId: null };
}

async function readJsonSafe<T>(
  res: Response,
): Promise<{ ok: boolean; status: number; data: T | null; raw: string }> {
  const raw = await res.text();
  try {
    return { ok: res.ok, status: res.status, data: JSON.parse(raw) as T, raw };
  } catch {
    return { ok: res.ok, status: res.status, data: null, raw };
  }
}

export function App() {
  const initialRoute = useMemo(
    () => (typeof window !== "undefined" ? parseRoute(window.location.pathname) : { tab: "jobs" as NavSection, jobId: null }),
    [],
  );

  const [tab, setTab] = useState<NavSection>(initialRoute.tab);
  const [selectedJobId, setSelectedJobId] = useState<string | null>(initialRoute.jobId);
  const [jobFilter, setJobFilter] = useState<JobFilter>("all");
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [sidebarCollapsed, setSidebarCollapsed] = useState<boolean>(() => {
    try {
      return localStorage.getItem("cloudbuild_sidebar_collapsed") === "1";
    } catch {
      return false;
    }
  });
  const [mode, setMode] = useState<"light" | "dark">(() => {
    if (typeof document !== "undefined") {
      return document.documentElement.dataset.mode === "dark" ? "dark" : "light";
    }
    return "light";
  });

  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // Selected job live detail + logs
  const [jobDetail, setJobDetail] = useState<JobRecord | null>(null);
  const [jobLogs, setJobLogs] = useState<string>("");
  const [loadingLogs, setLoadingLogs] = useState(false);
  const [cancellingJob, setCancellingJob] = useState(false);

  // Settings form state (controlled React state — NEVER clobbered by polling!)
  const configHydratedRef = useRef(false);
  const [cfgAllowOverflow, setCfgAllowOverflow] = useState(true);
  const [cfgUnlimitedCloud, setCfgUnlimitedCloud] = useState(true);
  const [cfgMaxCloud, setCfgMaxCloud] = useState("4");
  const [cfgOverflowPct, setCfgOverflowPct] = useState("85");
  const [cfgOverloadPct, setCfgOverloadPct] = useState("125");
  const [cfgWarmPct, setCfgWarmPct] = useState("80");
  const [cfgTimeoutSecs, setCfgTimeoutSecs] = useState("1800");
  const [cfgDefaultImage, setCfgDefaultImage] = useState<"rust-stable" | "bun-vite">("rust-stable");
  const [cfgSaving, setCfgSaving] = useState(false);
  const [cfgNotice, setCfgNotice] = useState<{ ok: boolean; text: string } | null>(null);

  // Route preview state
  const [pvOs, setPvOs] = useState("");
  const [pvArch, setPvArch] = useState("");
  const [pvTags, setPvTags] = useState("");
  const [pvFallback, setPvFallback] = useState<"container" | "none">("container");
  const [pvLoading, setPvLoading] = useState(false);
  const [pvResult, setPvResult] = useState<Record<string, unknown> | null>(null);

  const syncConfigForm = useCallback((cfg: ClusterConfig) => {
    setCfgAllowOverflow(cfg.allowCloudOverflow);
    setCfgUnlimitedCloud(cfg.maxCloudContainers === null);
    if (cfg.maxCloudContainers !== null) {
      setCfgMaxCloud(String(cfg.maxCloudContainers));
    }
    setCfgOverflowPct(String(Math.round(cfg.clusterOverflowRatio * 100)));
    setCfgOverloadPct(String(Math.round(cfg.nodeOverloadRatio * 100)));
    setCfgWarmPct(String(Math.round(cfg.warmMaxLoadRatio * 100)));
    setCfgTimeoutSecs(String(cfg.maxJobTimeoutSecs));
    setCfgDefaultImage(cfg.defaultCloudImage);
  }, []);

  const navigate = useCallback((nextTab: NavSection, jobId: string | null = null) => {
    setTab(nextTab);
    setSelectedJobId(jobId);
    if (typeof window !== "undefined") {
      const target =
        nextTab === "jobs" && jobId
          ? `/ui/jobs/${encodeURIComponent(jobId)}`
          : SECTION_PATH[nextTab];
      if (window.location.pathname !== target) {
        window.history.pushState({ tab: nextTab, jobId }, "", target);
      }
    }
  }, []);

  const toggleMode = useCallback(() => {
    setMode((prev) => {
      const next = prev === "dark" ? "light" : "dark";
      document.documentElement.dataset.mode = next;
      document.documentElement.style.colorScheme = next;
      try {
        localStorage.setItem("cloudbuild_mode", next);
      } catch {
        // ignore
      }
      return next;
    });
  }, []);

  const toggleSidebarCollapsed = useCallback(() => {
    setSidebarCollapsed((prev) => {
      const next = !prev;
      try {
        localStorage.setItem("cloudbuild_sidebar_collapsed", next ? "1" : "0");
      } catch {
        // ignore
      }
      return next;
    });
  }, []);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (
        e.key === "[" &&
        !e.metaKey &&
        !e.ctrlKey &&
        !e.altKey &&
        !(e.target instanceof HTMLInputElement) &&
        !(e.target instanceof HTMLTextAreaElement) &&
        !(e.target instanceof HTMLSelectElement)
      ) {
        toggleSidebarCollapsed();
      }
    };
    const onPopState = () => {
      const r = parseRoute(window.location.pathname);
      setTab(r.tab);
      setSelectedJobId(r.jobId);
    };
    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("popstate", onPopState);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("popstate", onPopState);
    };
  }, [toggleSidebarCollapsed]);

  const loadOverview = useCallback(async () => {
    try {
      const res = await fetch("/api/control/overview", {
        headers: { accept: "application/json" },
        credentials: "same-origin",
      });
      const parsed = await readJsonSafe<OverviewResponse & { error?: string }>(res);
      if (!parsed.ok || !parsed.data) {
        throw new Error(parsed.data?.error ?? `HTTP ${parsed.status}`);
      }
      setOverview(parsed.data);
      setError(null);
      if (!configHydratedRef.current && parsed.data.config) {
        configHydratedRef.current = true;
        syncConfigForm(parsed.data.config);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }, [syncConfigForm]);

  useEffect(() => {
    void loadOverview();
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") {
        void loadOverview();
      }
    }, 3000);
    return () => window.clearInterval(timer);
  }, [loadOverview]);

  const loadJobDetail = useCallback(async (jobId: string, quiet = false) => {
    if (!quiet) setLoadingLogs(true);
    try {
      const [jRes, lRes] = await Promise.all([
        fetch(`/api/control/jobs/${encodeURIComponent(jobId)}`, { credentials: "same-origin" }),
        fetch(`/api/control/jobs/${encodeURIComponent(jobId)}/logs?offset=0&limit=131072`, {
          credentials: "same-origin",
        }),
      ]);
      const jParsed = await readJsonSafe<JobRecord>(jRes);
      if (jParsed.ok && jParsed.data) setJobDetail(jParsed.data);
      const lParsed = await readJsonSafe<{ chunk?: string; text?: string; output?: string }>(lRes);
      if (lParsed.ok && lParsed.data) {
        setJobLogs(lParsed.data.chunk ?? lParsed.data.text ?? lParsed.data.output ?? "");
      }
    } finally {
      if (!quiet) setLoadingLogs(false);
    }
  }, []);

  // Auto-select the first job when entering Jobs with none selected
  const jobs = overview?.jobs ?? [];
  useEffect(() => {
    if (tab === "jobs" && !selectedJobId && jobs.length > 0 && jobs[0]) {
      setSelectedJobId(jobs[0].job_id);
    }
  }, [tab, selectedJobId, jobs]);

  useEffect(() => {
    if (tab !== "jobs" || !selectedJobId) return;
    void loadJobDetail(selectedJobId, false);
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") {
        void loadJobDetail(selectedJobId, true);
      }
    }, 2000);
    return () => window.clearInterval(timer);
  }, [tab, selectedJobId, loadJobDetail]);

  async function handleCancelJob(jobId: string) {
    setCancellingJob(true);
    try {
      const res = await fetch(`/api/control/jobs/${encodeURIComponent(jobId)}/cancel`, {
        method: "POST",
        credentials: "same-origin",
      });
      if (!res.ok) throw new Error(`Cancel failed (HTTP ${res.status})`);
      await Promise.all([loadOverview(), loadJobDetail(jobId, true)]);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setCancellingJob(false);
    }
  }

  async function saveConfig(e: React.FormEvent) {
    e.preventDefault();
    setCfgSaving(true);
    setCfgNotice(null);
    try {
      const overflowRatio = Math.min(1.5, Math.max(0.5, (Number(cfgOverflowPct) || 85) / 100));
      const overloadRatio = Math.min(4.0, Math.max(0.8, (Number(cfgOverloadPct) || 125) / 100));
      const warmRatio = Math.min(1.0, Math.max(0.0, (Number(cfgWarmPct) || 80) / 100));
      const maxCloud = cfgUnlimitedCloud
        ? null
        : Math.min(256, Math.max(1, Math.floor(Number(cfgMaxCloud) || 4)));
      const timeoutSecs = Math.min(14400, Math.max(30, Math.floor(Number(cfgTimeoutSecs) || 1800)));

      const res = await fetch("/api/control/config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        credentials: "same-origin",
        body: JSON.stringify({
          clusterOverflowRatio: overflowRatio,
          nodeOverloadRatio: overloadRatio,
          warmMaxLoadRatio: warmRatio,
          allowCloudOverflow: cfgAllowOverflow,
          maxCloudContainers: maxCloud,
          maxJobTimeoutSecs: timeoutSecs,
          defaultCloudImage: cfgDefaultImage,
        }),
      });
      const parsed = await readJsonSafe<{ ok?: boolean; config?: ClusterConfig; error?: string }>(res);
      if (!parsed.ok || !parsed.data?.config) {
        throw new Error(parsed.data?.error ?? `Save failed (HTTP ${parsed.status})`);
      }
      syncConfigForm(parsed.data.config);
      setOverview((prev) => (prev ? { ...prev, config: parsed.data!.config! } : prev));
      setCfgNotice({ ok: true, text: "Saved." });
    } catch (err) {
      setCfgNotice({ ok: false, text: err instanceof Error ? err.message : String(err) });
    } finally {
      setCfgSaving(false);
    }
  }

  async function runRoutePreview(e: React.FormEvent) {
    e.preventDefault();
    setPvLoading(true);
    try {
      const tags = pvTags
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      const res = await fetch("/api/control/route-preview", {
        method: "POST",
        headers: { "content-type": "application/json" },
        credentials: "same-origin",
        body: JSON.stringify({
          ...(pvOs ? { os: pvOs } : {}),
          ...(pvArch ? { arch: pvArch } : {}),
          ...(tags.length > 0 ? { require_tags: tags } : {}),
          fallback: pvFallback,
        }),
      });
      const parsed = await readJsonSafe<Record<string, unknown>>(res);
      setPvResult(parsed.data ?? { error: `HTTP ${parsed.status}` });
    } finally {
      setPvLoading(false);
    }
  }

  const origin = overview?.origin ?? (typeof window !== "undefined" ? window.location.origin : "");
  const fleet = overview?.fleet;
  const config = overview?.config;
  const nodes = overview?.nodes ?? [];
  const containers = overview?.containers ?? [];
  const builds = overview?.builds ?? [];
  const cacheStats = overview?.cacheStats ?? null;
  const mcpTools = overview?.mcpTools ?? [];

  const runningCount = (overview?.runningTaskJobs ?? 0) + (fleet?.activeMeshJobs ?? 0);
  const failedCount = jobs.filter((j) => j.status === "failed").length;
  const clusterLoadPct = Math.round((fleet?.clusterLoadRatio ?? 0) * 100);
  const overflowPct = Math.round((config?.clusterOverflowRatio ?? 0.85) * 100);

  const filteredJobs = useMemo(() => {
    return jobs.filter((j) => {
      if (jobFilter === "running") return j.status === "working";
      if (jobFilter === "completed") return j.status === "completed";
      if (jobFilter === "failed") return j.status === "failed" || j.status === "cancelled";
      return true;
    });
  }, [jobs, jobFilter]);

  const activeJob =
    (selectedJobId && jobDetail?.job_id === selectedJobId ? jobDetail : null) ??
    jobs.find((j) => j.job_id === selectedJobId) ??
    null;

  const totalCacheBytes = useMemo(
    () => (cacheStats?.blobs ?? []).reduce((sum, b) => sum + (b.bytes ?? 0), 0),
    [cacheStats],
  );
  const cacheHitRate = useMemo(() => {
    const hits = (cacheStats?.tools ?? []).reduce((sum, t) => sum + (t.hits7d ?? 0), 0);
    const misses = (cacheStats?.tools ?? []).reduce((sum, t) => sum + (t.misses7d ?? 0), 0);
    return hits + misses > 0 ? `${((hits / (hits + misses)) * 100).toFixed(1)}%` : "—";
  }, [cacheStats]);

  const navItemClass = (active: boolean, collapsed: boolean) =>
    `w-full flex items-center ${
      collapsed ? "justify-center px-0" : "justify-between px-2.5"
    } gap-2 py-1.5 rounded-md text-xs font-medium transition-colors ${
      active
        ? "bg-[var(--cb-surface)] text-[var(--cb-ink)] font-semibold shadow-[0_1px_2px_rgba(0,0,0,0.04)] border border-[var(--cb-hair)]"
        : "border border-transparent text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar-hover)] hover:text-[var(--cb-ink)]"
    }`;

  const handleNavClick = (ev: React.MouseEvent, next: NavSection) => {
    if (ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey) return;
    ev.preventDefault();
    navigate(next);
    setSidebarOpen(false);
  };

  const renderSidebar = (collapsed: boolean) => (
    <div className="flex flex-col h-full bg-[var(--cb-sidebar)] border-r border-[var(--cb-hair)] select-none">
      {/* Brand header */}
      <div
        className={`h-11 ${
          collapsed ? "px-2 justify-center" : "px-3 justify-between"
        } flex items-center border-b border-[var(--cb-hair)] shrink-0`}
      >
        <button
          type="button"
          onClick={() => (collapsed ? toggleSidebarCollapsed() : navigate("jobs"))}
          title={collapsed ? "Expand sidebar ([)" : "CloudBuild"}
          className="cb-wordmark hover:opacity-85 transition-opacity"
        >
          <CloudBuildMark size={24} />
          {!collapsed && <span>cloudbuild</span>}
        </button>

        {!collapsed && (
          <div className="flex items-center gap-1">
            <span
              title={error ? "Disconnected" : "Live"}
              className={`size-2 rounded-full mr-0.5 ${error ? "bg-amber-500" : "bg-emerald-500"}`}
            />
            <button
              type="button"
              onClick={toggleSidebarCollapsed}
              title="Collapse sidebar ([)"
              aria-label="Collapse sidebar"
              className="hidden lg:inline-flex p-1 rounded text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar-hover)] hover:text-[var(--cb-ink)]"
            >
              <SidebarSimpleIcon size={15} />
            </button>
            <button
              type="button"
              onClick={() => setSidebarOpen(false)}
              aria-label="Close sidebar"
              className="lg:hidden p-1 rounded text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar-hover)]"
            >
              <XIcon size={15} />
            </button>
          </div>
        )}
      </div>

      {/* Navigation */}
      <nav className={`flex-1 overflow-y-auto ${collapsed ? "px-1.5" : "px-2"} py-2.5 space-y-0.5`}>
        <a
          href="/"
          title="Jobs"
          onClick={(e) => handleNavClick(e, "jobs")}
          className={navItemClass(tab === "jobs", collapsed)}
        >
          <span className="flex items-center gap-2 min-w-0">
            <TerminalWindowIcon size={15} weight={tab === "jobs" ? "fill" : "regular"} />
            {!collapsed && <span className="truncate">Jobs</span>}
          </span>
          {!collapsed && runningCount > 0 && (
            <span className="text-[10px] font-mono px-1.5 py-0.5 rounded bg-sky-500/15 text-sky-600 dark:text-sky-400">
              {runningCount}
            </span>
          )}
        </a>

        <a
          href="/ui/nodes"
          title="Nodes"
          onClick={(e) => handleNavClick(e, "nodes")}
          className={navItemClass(tab === "nodes", collapsed)}
        >
          <span className="flex items-center gap-2 min-w-0">
            <HardDrivesIcon size={15} weight={tab === "nodes" ? "fill" : "regular"} />
            {!collapsed && <span className="truncate">Nodes</span>}
          </span>
          {!collapsed && fleet && (
            <span className="text-[10px] font-mono text-[var(--cb-ink-3)]">
              {fleet.onlineNodes}/{fleet.totalNodes}
            </span>
          )}
        </a>

        <a
          href="/ui/cache"
          title="Cache"
          onClick={(e) => handleNavClick(e, "cache")}
          className={navItemClass(tab === "cache", collapsed)}
        >
          <span className="flex items-center gap-2 min-w-0">
            <DatabaseIcon size={15} weight={tab === "cache" ? "fill" : "regular"} />
            {!collapsed && <span className="truncate">Cache</span>}
          </span>
        </a>

        <a
          href="/ui/settings"
          title="Settings"
          onClick={(e) => handleNavClick(e, "settings")}
          className={navItemClass(tab === "settings", collapsed)}
        >
          <span className="flex items-center gap-2 min-w-0">
            <SlidersHorizontalIcon size={15} weight={tab === "settings" ? "fill" : "regular"} />
            {!collapsed && <span className="truncate">Settings</span>}
          </span>
        </a>

        <a
          href="/ui/mcp"
          title="MCP"
          onClick={(e) => handleNavClick(e, "mcp")}
          className={navItemClass(tab === "mcp", collapsed)}
        >
          <span className="flex items-center gap-2 min-w-0">
            <PlugsConnectedIcon size={15} weight={tab === "mcp" ? "fill" : "regular"} />
            {!collapsed && <span className="truncate">MCP</span>}
          </span>
          {!collapsed && mcpTools.length > 0 && (
            <span className="text-[10px] font-mono text-[var(--cb-ink-3)]">{mcpTools.length}</span>
          )}
        </a>
      </nav>

      {/* Compact live metrics footer */}
      {!collapsed && (
        <div className="px-3 py-2 border-t border-[var(--cb-hair)] space-y-1 text-[11px] font-mono shrink-0">
          <div className="flex items-center justify-between text-[var(--cb-ink-3)]">
            <span>Fleet</span>
            <span className="text-[var(--cb-ink)]">
              {fleet ? `${fleet.onlineNodes}/${fleet.totalNodes} · ${fleet.totalCores}c` : "—"}
            </span>
          </div>
          <div className="flex items-center justify-between text-[var(--cb-ink-3)]">
            <span>Load</span>
            <span
              className={
                clusterLoadPct > overflowPct
                  ? "text-amber-600 dark:text-amber-400 font-semibold"
                  : "text-[var(--cb-ink)]"
              }
            >
              {fleet ? `${clusterLoadPct}% / ${overflowPct}%` : "—"}
            </span>
          </div>
          <div className="flex items-center justify-between text-[var(--cb-ink-3)]">
            <span>Active</span>
            <span className="text-[var(--cb-ink)]">{loading ? "—" : runningCount}</span>
          </div>
          <div className="flex items-center justify-between text-[var(--cb-ink-3)]">
            <span>Cache</span>
            <span className="text-[var(--cb-ink)]">
              {cacheStats ? `${cacheHitRate} · ${formatBytes(totalCacheBytes)}` : "—"}
            </span>
          </div>
        </div>
      )}

      {/* Compact bottom controls */}
      <div
        className={`${
          collapsed
            ? "px-1.5 py-2 flex-col items-center gap-1"
            : "px-2.5 py-2 items-center justify-between gap-1.5"
        } border-t border-[var(--cb-hair)] flex shrink-0`}
      >
        {!collapsed ? (
          <span className="text-[11px] font-mono text-[var(--cb-ink-2)] truncate">
            {config?.allowCloudOverflow === false
              ? "overflow off"
              : config?.maxCloudContainers === null
                ? "cloud ∞"
                : `cloud ≤${config?.maxCloudContainers ?? "—"}`}
          </span>
        ) : (
          <button
            type="button"
            onClick={toggleSidebarCollapsed}
            title="Expand sidebar ([)"
            aria-label="Expand sidebar"
            className="size-7 rounded flex items-center justify-center text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar-hover)] hover:text-[var(--cb-ink)]"
          >
            <SidebarSimpleIcon size={15} />
          </button>
        )}
        <div className={`flex ${collapsed ? "flex-col" : ""} items-center gap-0.5 shrink-0`}>
          <RefreshButton onClick={() => void loadOverview()} aria-label="Refresh" />
          <button
            type="button"
            onClick={toggleMode}
            aria-label="Toggle color mode"
            title={mode === "dark" ? "Switch to light mode" : "Switch to dark mode"}
            className="size-7 rounded flex items-center justify-center text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar-hover)] hover:text-[var(--cb-ink)]"
          >
            {mode === "dark" ? <SunIcon size={14} /> : <MoonIcon size={14} />}
          </button>
        </div>
      </div>
    </div>
  );

  return (
    <div className="h-screen w-screen overflow-hidden flex bg-[var(--cb-paper)] text-[var(--cb-ink)]">
      <aside
        className={`hidden lg:block shrink-0 h-full transition-[width] duration-150 ease-out ${
          sidebarCollapsed ? "w-[52px]" : "w-[212px]"
        }`}
      >
        {renderSidebar(sidebarCollapsed)}
      </aside>

      {sidebarOpen && (
        <div className="fixed inset-0 z-40 lg:hidden flex">
          <div className="w-[228px] max-w-[80vw] h-full shadow-2xl">{renderSidebar(false)}</div>
          <button
            type="button"
            aria-label="Close navigation"
            onClick={() => setSidebarOpen(false)}
            className="flex-1 bg-black/45"
          />
        </div>
      )}

      <div className="flex-1 min-w-0 h-full flex flex-col overflow-hidden">
        {/* Compact 44px contextual bar */}
        <header className="h-11 px-3 sm:px-4 border-b border-[var(--cb-hair)] bg-[var(--cb-surface)] flex items-center justify-between gap-3 shrink-0">
          <div className="flex items-center gap-2.5 min-w-0">
            <button
              type="button"
              onClick={() => setSidebarOpen(true)}
              aria-label="Open navigation"
              className="lg:hidden p-1 -ml-1 rounded text-[var(--cb-ink-2)] hover:bg-[var(--cb-sidebar)]"
            >
              <ListIcon size={17} />
            </button>
            <h1 className="font-display font-bold text-sm tracking-tight truncate">
              {SECTION_TITLE[tab]}
            </h1>
            {tab === "jobs" && (
              <span className="text-[11px] font-mono text-[var(--cb-ink-3)] truncate">
                {runningCount} running · {failedCount} failed · {jobs.length} tasks · {builds.length} builds
              </span>
            )}
            {tab === "nodes" && fleet && (
              <span className="text-[11px] font-mono text-[var(--cb-ink-3)] truncate">
                {fleet.onlineNodes}/{fleet.totalNodes} online · {fleet.totalCores} cores ·{" "}
                {Math.round(fleet.totalRamMb / 1024)} GiB · {clusterLoadPct}% load
              </span>
            )}
            {tab === "cache" && (
              <span className="text-[11px] font-mono text-[var(--cb-ink-3)] truncate">
                {formatBytes(totalCacheBytes)} in R2 · {cacheHitRate} 7d hit rate
              </span>
            )}
            {tab === "settings" && config && (
              <span className="text-[11px] font-mono text-[var(--cb-ink-3)] truncate">
                overflow {overflowPct}% · overload {Math.round(config.nodeOverloadRatio * 100)}% ·{" "}
                {config.maxCloudContainers === null
                  ? "unlimited cloud"
                  : `max ${config.maxCloudContainers} cloud`}
              </span>
            )}
            {tab === "mcp" && (
              <span className="text-[11px] font-mono text-[var(--cb-ink-3)] truncate">
                {mcpTools.length} tools · Streamable HTTP JSON-RPC 2.0
              </span>
            )}
          </div>

          <div className="flex items-center gap-2 shrink-0">
            {tab === "jobs" && (
              <div className="inline-flex items-center rounded-md border border-[var(--cb-hair)] bg-[var(--cb-paper)] p-0.5 text-[11px] font-mono">
                {(["all", "running", "completed", "failed"] as const).map((f) => (
                  <button
                    key={f}
                    type="button"
                    onClick={() => setJobFilter(f)}
                    className={`px-2 py-0.5 rounded transition-colors ${
                      jobFilter === f
                        ? "bg-[var(--cb-surface)] text-[var(--cb-ink)] font-semibold shadow-xs"
                        : "text-[var(--cb-ink-3)] hover:text-[var(--cb-ink)]"
                    }`}
                  >
                    {f}
                  </button>
                ))}
              </div>
            )}
          </div>
        </header>

        {error && (
          <div className="px-4 py-2 bg-[var(--cb-paper)] border-b border-[var(--cb-hair)] shrink-0">
            <Banner icon={<WarningCircleIcon size={16} />} title="API Error" description={error} />
          </div>
        )}

        {/* JOBS — Master-detail split view + streaming build sessions */}
        {tab === "jobs" && (
          <div className="flex-1 min-h-0 flex flex-col lg:flex-row overflow-hidden">
            {/* Left job list */}
            <div className="w-full lg:w-[360px] xl:w-[400px] shrink-0 border-b lg:border-b-0 lg:border-r border-[var(--cb-hair)] bg-[var(--cb-surface)] flex flex-col overflow-hidden max-h-[42vh] lg:max-h-none">
              <div className="px-3 py-1.5 border-b border-[var(--cb-hair)] bg-[var(--cb-sidebar)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)] flex items-center justify-between shrink-0">
                <span>Remote Jobs ({filteredJobs.length})</span>
                <span>/jobs &amp; /mcp</span>
              </div>
              <div className="flex-1 min-h-0 overflow-y-auto divide-y divide-[var(--cb-hair)]">
                {filteredJobs.length === 0 ? (
                  <div className="p-4 text-xs font-mono text-[var(--cb-ink-3)]">
                    No remote jobs matching filter.
                  </div>
                ) : (
                  filteredJobs.map((j) => {
                    const selected = j.job_id === selectedJobId;
                    const cmd = Array.isArray(j.command) ? j.command.join(" ") : String(j.command ?? "");
                    return (
                      <button
                        key={j.job_id}
                        type="button"
                        onClick={() => navigate("jobs", j.job_id)}
                        className={`w-full text-left px-3 py-2.5 transition-colors flex items-start gap-2.5 ${
                          selected ? "bg-[var(--cb-row-selected)]" : "hover:bg-[var(--cb-paper)]"
                        }`}
                      >
                        <div className="mt-0.5">
                          <JobStatusIcon status={j.status} />
                        </div>
                        <div className="min-w-0 flex-1 space-y-0.5">
                          <div className="font-mono text-xs font-medium text-[var(--cb-ink)] truncate">
                            {cmd || j.job_id}
                          </div>
                          <div className="flex items-center justify-between gap-2 text-[11px] font-mono text-[var(--cb-ink-3)]">
                            <span className="truncate">{j.routed_to ?? "pending"}</span>
                            <span className="shrink-0">
                              {j.duration_ms != null ? formatDuration(j.duration_ms) : formatAgo(j.created_at)}
                            </span>
                          </div>
                        </div>
                      </button>
                    );
                  })
                )}

                {builds.length > 0 && (
                  <>
                    <div className="px-3 py-1.5 bg-[var(--cb-sidebar)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)] flex items-center justify-between sticky top-0">
                      <span>Streaming Builds ({builds.length})</span>
                      <span>CLI / Mesh</span>
                    </div>
                    {builds.slice(0, 20).map((b) => (
                      <div
                        key={b.sessionId}
                        className="px-3 py-2 flex items-center justify-between gap-2 text-[11px] font-mono"
                      >
                        <div className="min-w-0">
                          <div className="text-[var(--cb-ink)] font-medium truncate">{b.workspaceId}</div>
                          <div className="text-[var(--cb-ink-3)] truncate">
                            {b.routedTo ?? b.instance} · {b.imageName}
                          </div>
                        </div>
                        <div className="flex items-center gap-1.5 shrink-0">
                          <Badge variant={b.coldStart ? "secondary" : "success"}>
                            {b.coldStart ? "cold" : "warm"}
                          </Badge>
                          <span className="text-[var(--cb-ink-3)]">{formatAgo(b.startedAt)}</span>
                        </div>
                      </div>
                    ))}
                  </>
                )}
              </div>
            </div>

            {/* Right detail pane */}
            <div className="flex-1 min-w-0 min-h-0 overflow-hidden">
              {activeJob ? (
                <JobDetail
                  job={activeJob}
                  logs={jobLogs}
                  loadingLogs={loadingLogs}
                  cancelling={cancellingJob}
                  onCancel={(id) => void handleCancelJob(id)}
                />
              ) : (
                <div className="h-full flex items-center justify-center p-6">
                  <Empty
                    size="sm"
                    icon={<TerminalWindowIcon size={24} />}
                    title="Select a job to inspect logs"
                    commandLine="cloudbuild exec -- cargo test"
                  />
                </div>
              )}
            </div>
          </div>
        )}

        {/* NODES — Full-bleed dense fleet table + active containers */}
        {tab === "nodes" && (
          <div className="flex-1 min-h-0 overflow-auto bg-[var(--cb-surface)]">
            {nodes.length === 0 ? (
              <div className="p-6">
                <Empty
                  size="sm"
                  icon={<HardDrivesIcon size={24} />}
                  title="No mesh nodes registered"
                  commandLine="cloudbuild daemon install"
                />
              </div>
            ) : (
              <table className="w-full text-left text-xs font-mono">
                <thead className="sticky top-0 border-b border-[var(--cb-hair)] text-[10px] uppercase tracking-wider text-[var(--cb-ink-3)] bg-[var(--cb-sidebar)]">
                  <tr>
                    <th className="px-3 py-2">Node</th>
                    <th className="px-3 py-2">Platform</th>
                    <th className="px-3 py-2">Capacity</th>
                    <th className="px-3 py-2">CPU Load</th>
                    <th className="px-3 py-2">Slots</th>
                    <th className="px-3 py-2">Roles</th>
                    <th className="px-3 py-2">Tags</th>
                    <th className="px-3 py-2 text-right">Status</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[var(--cb-hair)]">
                  {nodes.map((n) => {
                    const cap = n.capabilities ?? {};
                    const tel = n.telemetry ?? {};
                    const cores = Math.max(1, cap.cpu_cores ?? 1);
                    const load = Math.max(0, tel.load_avg_1m ?? 0);
                    const ratio = load / cores;
                    const pct = Math.round(ratio * 100);
                    const overloadRatio = config?.nodeOverloadRatio ?? 1.25;
                    const overflowRatio = config?.clusterOverflowRatio ?? 0.85;
                    const barColor =
                      ratio > overloadRatio
                        ? "bg-rose-500"
                        : ratio > overflowRatio
                          ? "bg-amber-500"
                          : "bg-emerald-500";
                    return (
                      <tr key={n.node_id} className="hover:bg-[var(--cb-paper)]">
                        <td className="px-3 py-2">
                          <div className="flex items-center gap-2">
                            <span
                              className={`size-2 rounded-full shrink-0 ${
                                n.online ? "bg-emerald-500" : "bg-rose-500"
                              }`}
                            />
                            <div>
                              <div className="font-semibold text-[var(--cb-ink)]">{n.node_id}</div>
                              {cap.direct_url && (
                                <div className="text-[10px] text-[var(--cb-ink-3)]">{cap.direct_url}</div>
                              )}
                            </div>
                          </div>
                        </td>
                        <td className="px-3 py-2 text-[var(--cb-ink-2)]">
                          {cap.os ?? "?"}/{cap.arch ?? "?"}
                        </td>
                        <td className="px-3 py-2">
                          {cap.cpu_cores ?? 0}c · {Math.round((cap.total_memory_mb ?? 0) / 1024)}G
                        </td>
                        <td className="px-3 py-2 w-40">
                          {n.online ? (
                            <div className="space-y-1">
                              <div className="flex justify-between text-[11px]">
                                <span>{pct}%</span>
                                <span className="text-[var(--cb-ink-3)]">{load.toFixed(1)}</span>
                              </div>
                              <div className="h-1.5 rounded-full bg-[var(--cb-hair)] overflow-hidden">
                                <div
                                  className={`h-full rounded-full ${barColor}`}
                                  style={{ width: `${Math.min(100, pct)}%` }}
                                />
                              </div>
                            </div>
                          ) : (
                            <span className="text-[var(--cb-ink-3)]">—</span>
                          )}
                        </td>
                        <td className="px-3 py-2">
                          {n.online ? `${tel.active_jobs ?? 0}/${cap.max_concurrency ?? 0}` : "—"}
                        </td>
                        <td className="px-3 py-2 text-[var(--cb-ink-3)]">
                          {(cap.roles && cap.roles.length > 0 ? cap.roles : ["compute"]).join(", ")}
                        </td>
                        <td
                          className="px-3 py-2 text-[var(--cb-ink-3)] max-w-[220px] truncate"
                          title={(cap.tags ?? []).join(", ")}
                        >
                          {(cap.tags ?? []).slice(0, 5).join(", ") || "—"}
                        </td>
                        <td className="px-3 py-2 text-right">
                          <Badge variant={n.online ? "success" : "error"}>
                            {n.online ? "online" : "offline"}
                          </Badge>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            )}

            {containers.length > 0 && (
              <div className="border-t border-[var(--cb-hair)]">
                <div className="px-3 py-2 bg-[var(--cb-sidebar)] border-b border-[var(--cb-hair)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
                  Cloudflare Containers ({containers.length})
                </div>
                <table className="w-full text-left text-xs font-mono">
                  <tbody className="divide-y divide-[var(--cb-hair)]">
                    {containers.map((c, idx) => (
                      <tr key={c.instanceId ?? idx} className="hover:bg-[var(--cb-paper)]">
                        <td className="px-3 py-2 font-semibold">{c.workspaceId ?? "—"}</td>
                        <td className="px-3 py-2 text-[var(--cb-ink-3)]">{c.instanceId ?? "—"}</td>
                        <td className="px-3 py-2">{c.activeSessions ?? 0} active</td>
                        <td className="px-3 py-2 text-[var(--cb-ink-3)]">{c.totalJobs ?? 0} jobs</td>
                        <td className="px-3 py-2 text-right text-[var(--cb-ink-3)]">
                          {formatAgo(c.lastSeenAt)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}

        {/* CACHE — Dense R2 & VFS tables */}
        {tab === "cache" && (
          <div className="flex-1 min-h-0 overflow-auto p-4 space-y-4">
            <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] overflow-hidden">
              <div className="px-3 py-2 bg-[var(--cb-sidebar)] border-b border-[var(--cb-hair)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
                R2 Blob Storage
              </div>
              <table className="w-full text-left text-xs font-mono">
                <thead className="border-b border-[var(--cb-hair)] text-[10px] uppercase tracking-wider text-[var(--cb-ink-3)]">
                  <tr>
                    <th className="px-3 py-2">Bucket</th>
                    <th className="px-3 py-2">Blobs</th>
                    <th className="px-3 py-2 text-right">Size</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[var(--cb-hair)]">
                  {(cacheStats?.blobs ?? []).length === 0 ? (
                    <tr>
                      <td colSpan={3} className="px-3 py-4 text-[var(--cb-ink-3)]">
                        No cached blobs yet.
                      </td>
                    </tr>
                  ) : (
                    cacheStats!.blobs.map((b) => (
                      <tr key={b.bucket} className="hover:bg-[var(--cb-paper)]">
                        <td className="px-3 py-2 font-semibold">{b.bucket}</td>
                        <td className="px-3 py-2">{b.count.toLocaleString()}</td>
                        <td className="px-3 py-2 text-right">{formatBytes(b.bytes)}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>

            <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] overflow-hidden">
              <div className="px-3 py-2 bg-[var(--cb-sidebar)] border-b border-[var(--cb-hair)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
                VFS Trees &amp; 7-Day Hit Rate
              </div>
              <table className="w-full text-left text-xs font-mono">
                <thead className="border-b border-[var(--cb-hair)] text-[10px] uppercase tracking-wider text-[var(--cb-ink-3)]">
                  <tr>
                    <th className="px-3 py-2">Tool</th>
                    <th className="px-3 py-2">Trees</th>
                    <th className="px-3 py-2">Hits / Misses</th>
                    <th className="px-3 py-2 text-right">Hit Rate</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[var(--cb-hair)]">
                  {(cacheStats?.tools ?? []).length === 0 ? (
                    <tr>
                      <td colSpan={4} className="px-3 py-4 text-[var(--cb-ink-3)]">
                        No VFS trees published yet.
                      </td>
                    </tr>
                  ) : (
                    cacheStats!.tools.map((t) => {
                      const tot = t.hits7d + t.misses7d;
                      const rate = tot > 0 ? `${((t.hits7d / tot) * 100).toFixed(1)}%` : "—";
                      return (
                        <tr key={t.tool} className="hover:bg-[var(--cb-paper)]">
                          <td className="px-3 py-2 font-semibold">{t.tool}</td>
                          <td className="px-3 py-2">{t.trees}</td>
                          <td className="px-3 py-2">
                            {t.hits7d} / {t.misses7d}
                          </td>
                          <td className="px-3 py-2 text-right">{rate}</td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        )}

        {/* SETTINGS — Dense 2-column Kumo form (exact spock cloud layout!) */}
        {tab === "settings" && (
          <div className="flex-1 min-h-0 overflow-y-auto p-4">
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4 max-w-5xl">
              {/* Left: Cluster Limits & Routing */}
              <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] p-4 space-y-3">
                <div>
                  <h2 className="font-display font-bold text-sm">Cluster Limits &amp; Routing</h2>
                  <p className="text-xs text-[var(--cb-ink-3)] mt-0.5">
                    Persisted in KeystoneDB. Applied immediately to mesh routing, cloud overflow, and job watchdogs.
                  </p>
                </div>

                <form onSubmit={(e) => void saveConfig(e)} className="space-y-3">
                  <div className="space-y-2">
                    <Switch
                      label="Allow elastic Cloudflare Container overflow"
                      checked={cfgAllowOverflow}
                      onCheckedChange={setCfgAllowOverflow}
                    />
                    <Switch
                      label="Unlimited cloud containers"
                      checked={cfgUnlimitedCloud}
                      onCheckedChange={setCfgUnlimitedCloud}
                    />
                  </div>

                  <div className="grid grid-cols-2 gap-3">
                    {!cfgUnlimitedCloud && (
                      <Input
                        label="Max cloud containers"
                        type="number"
                        min={1}
                        max={256}
                        value={cfgMaxCloud}
                        onChange={(e) => setCfgMaxCloud(e.target.value)}
                      />
                    )}
                    <Input
                      label="Cluster overflow (%)"
                      type="number"
                      min={50}
                      max={150}
                      value={cfgOverflowPct}
                      onChange={(e) => setCfgOverflowPct(e.target.value)}
                    />
                    <Input
                      label="Node overload (%)"
                      type="number"
                      min={80}
                      max={400}
                      value={cfgOverloadPct}
                      onChange={(e) => setCfgOverloadPct(e.target.value)}
                    />
                    <Input
                      label="Warm cache cutoff (%)"
                      type="number"
                      min={0}
                      max={100}
                      value={cfgWarmPct}
                      onChange={(e) => setCfgWarmPct(e.target.value)}
                    />
                    <Input
                      label="Max job timeout (s)"
                      type="number"
                      min={30}
                      max={14400}
                      value={cfgTimeoutSecs}
                      onChange={(e) => setCfgTimeoutSecs(e.target.value)}
                    />
                    <div>
                      <label className="block text-xs font-medium text-[var(--cb-ink-2)] mb-1">
                        Default cloud image
                      </label>
                      <select
                        value={cfgDefaultImage}
                        onChange={(e) =>
                          setCfgDefaultImage(e.target.value as "rust-stable" | "bun-vite")
                        }
                        className="w-full h-9 rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-paper)] px-2.5 font-mono text-xs text-[var(--cb-ink)] focus:outline-none focus:ring-1 focus:ring-[var(--cb-brand)]"
                      >
                        <option value="rust-stable">rust-stable</option>
                        <option value="bun-vite">bun-vite</option>
                      </select>
                    </div>
                  </div>

                  <div className="flex items-center gap-3 pt-1">
                    <Button
                      type="submit"
                      size="sm"
                      variant="primary"
                      disabled={cfgSaving}
                      icon={<FloppyDiskIcon size={14} />}
                    >
                      {cfgSaving ? "Saving…" : "Save"}
                    </Button>
                    {cfgNotice && (
                      <span
                        className={`text-xs font-mono ${
                          cfgNotice.ok
                            ? "text-emerald-600 dark:text-emerald-400"
                            : "text-rose-600 dark:text-rose-400"
                        }`}
                      >
                        {cfgNotice.text}
                      </span>
                    )}
                  </div>
                </form>
              </div>

              {/* Right: Route Previewer + CLI & MCP */}
              <div className="space-y-4">
                <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] p-4 space-y-3">
                  <h2 className="font-display font-bold text-sm">Route Preview</h2>
                  <form onSubmit={(e) => void runRoutePreview(e)} className="space-y-3">
                    <div className="grid grid-cols-2 gap-3">
                      <div>
                        <label className="block text-xs font-medium text-[var(--cb-ink-2)] mb-1">
                          OS
                        </label>
                        <select
                          value={pvOs}
                          onChange={(e) => setPvOs(e.target.value)}
                          className="w-full h-9 rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-paper)] px-2.5 font-mono text-xs text-[var(--cb-ink)]"
                        >
                          <option value="">any</option>
                          <option value="linux">linux</option>
                          <option value="macos">macos</option>
                          <option value="windows">windows</option>
                        </select>
                      </div>
                      <div>
                        <label className="block text-xs font-medium text-[var(--cb-ink-2)] mb-1">
                          Arch
                        </label>
                        <select
                          value={pvArch}
                          onChange={(e) => setPvArch(e.target.value)}
                          className="w-full h-9 rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-paper)] px-2.5 font-mono text-xs text-[var(--cb-ink)]"
                        >
                          <option value="">any</option>
                          <option value="x86_64">x86_64</option>
                          <option value="aarch64">aarch64</option>
                        </select>
                      </div>
                      <Input
                        label="Require tags (csv)"
                        type="text"
                        placeholder="docker, xcode"
                        value={pvTags}
                        onChange={(e) => setPvTags(e.target.value)}
                      />
                      <div>
                        <label className="block text-xs font-medium text-[var(--cb-ink-2)] mb-1">
                          Fallback
                        </label>
                        <select
                          value={pvFallback}
                          onChange={(e) => setPvFallback(e.target.value as "container" | "none")}
                          className="w-full h-9 rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-paper)] px-2.5 font-mono text-xs text-[var(--cb-ink)]"
                        >
                          <option value="container">container</option>
                          <option value="none">none</option>
                        </select>
                      </div>
                    </div>

                    <Button
                      type="submit"
                      size="sm"
                      variant="secondary"
                      disabled={pvLoading}
                      icon={<PlayIcon size={12} weight="fill" />}
                    >
                      {pvLoading ? "Testing…" : "Dry-run Route"}
                    </Button>
                  </form>

                  {pvResult && (
                    <pre className="p-2.5 rounded-md border cb-term text-[11px] font-mono overflow-x-auto max-h-56">
                      {JSON.stringify(pvResult, null, 2)}
                    </pre>
                  )}
                </div>

                <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] p-4 space-y-3">
                  <h2 className="font-display font-bold text-sm">CLI &amp; MCP</h2>
                  <div className="space-y-2.5">
                    <div>
                      <div className="text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)] mb-1">
                        Fleet Status
                      </div>
                      <ClipboardText size="sm" text="cloudbuild nodes" />
                    </div>
                    <div>
                      <div className="text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)] mb-1">
                        Dashboard TUI
                      </div>
                      <ClipboardText size="sm" text="cloudbuild dash" />
                    </div>
                    <div>
                      <div className="text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)] mb-1">
                        MCP Endpoint
                      </div>
                      <ClipboardText size="sm" text={`${origin}/mcp`} />
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        )}

        {/* MCP — Endpoint snippet + dense tools reference */}
        {tab === "mcp" && (
          <div className="flex-1 min-h-0 overflow-auto p-4 space-y-4">
            <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] p-4 space-y-3 max-w-4xl">
              <div className="flex items-center justify-between gap-3">
                <div>
                  <h2 className="font-display font-bold text-sm">Remote MCP Endpoint</h2>
                  <p className="text-xs text-[var(--cb-ink-3)] mt-0.5">
                    Streamable HTTP JSON-RPC 2.0 (MCP 2025-03-26) · Supports io.modelcontextprotocol/files &amp; tasks
                  </p>
                </div>
                <ClipboardText size="sm" text={`${origin}/mcp`} />
              </div>
              <pre className="p-3 rounded-md border cb-term text-[11px] font-mono overflow-x-auto">
{JSON.stringify(
  {
    mcpServers: {
      cloudbuild: {
        url: `${origin}/mcp`,
        headers: { Authorization: "Bearer <CLOUDBUILD_TOKEN>" },
      },
    },
  },
  null,
  2,
)}
              </pre>
            </div>

            <div className="rounded-lg border border-[var(--cb-hair)] bg-[var(--cb-surface)] overflow-hidden max-w-4xl">
              <div className="px-3 py-2 bg-[var(--cb-sidebar)] border-b border-[var(--cb-hair)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
                Exposed Tools ({mcpTools.length})
              </div>
              <table className="w-full text-left text-xs">
                <thead className="border-b border-[var(--cb-hair)] text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
                  <tr>
                    <th className="px-3 py-2">Tool</th>
                    <th className="px-3 py-2">Description</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[var(--cb-hair)]">
                  {mcpTools.map((t) => (
                    <tr key={t.name} className="hover:bg-[var(--cb-paper)]">
                      <td className="px-3 py-2 font-mono font-semibold text-[var(--cb-ink)] whitespace-nowrap">
                        {t.name}
                      </td>
                      <td className="px-3 py-2 text-[var(--cb-ink-2)]">{t.description}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
