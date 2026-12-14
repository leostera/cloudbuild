// Control Plane JSON API (`/api/control/*`) backing the Web Control Plane UI:
// - GET  /api/control/overview        — unified live fleet, jobs, recent builds, limits & cache stats
// - GET  /api/control/config          — live KeystoneDB-backed ClusterConfig
// - PUT  /api/control/config          — update live ClusterConfig (takes effect immediately)
// - GET  /api/control/jobs/:id        — inspect a single job with hydrated artifact links
// - GET  /api/control/jobs/:id/logs   — read live/captured stdout & stderr logs
// - POST /api/control/jobs/:id/cancel — cooperatively cancel a running job
// - POST /api/control/route-preview   — dry-run routing against live fleet & limits

import type { WorkerEnv } from "./build-box.ts";
import { getMcpToolDescriptors } from "./mcp.ts";
import {
  getBuildStats,
  getClusterConfig,
  listBuilds,
  setClusterConfig,
  type ClusterConfigPatch,
} from "./metadata.ts";
import { hydrateJobArtifacts, type JobRecord } from "./r2-storage.ts";

interface FleetNodeRaw {
  node_id: string;
  online: boolean;
  capabilities?: {
    os?: string;
    arch?: string;
    cpu_cores?: number;
    total_memory_mb?: number;
    max_concurrency?: number;
    tags?: string[];
    roles?: string[];
    direct_url?: string;
    storage_max_bytes?: number;
    gpus?: Array<{ model?: string }>;
  };
  telemetry?: {
    active_jobs?: number;
    load_avg_1m?: number;
    free_memory_mb?: number;
    warm_workspaces?: string[];
    last_heartbeat_ms?: number;
  } | null;
  total_jobs?: number;
  connected_at?: string | null;
  last_seen_at?: string;
}

export async function buildControlOverview(env: WorkerEnv, origin: string) {
  const [config, buildStats, builds, nodesRaw, jobsRaw, cacheStats] = await Promise.all([
    getClusterConfig(env.KEYSTONE),
    getBuildStats(env.KEYSTONE),
    listBuilds(env.KEYSTONE, { limit: 30 }),
    env.MESH_HUB
      ? env.MESH_HUB.getByName("global")
          .fetch("http://mesh/mesh/nodes")
          .then((r) => (r.ok ? r.json() : { nodes: [], containers: [] }))
          .catch(() => ({ nodes: [], containers: [] }))
      : Promise.resolve({ nodes: [], containers: [] }),
    env.JOB_HUB
      ? env.JOB_HUB.getByName("global")
          .fetch("http://jobs/internal/jobs?limit=50")
          .then((r) => (r.ok ? r.json() : { jobs: [] }))
          .catch(() => ({ jobs: [] }))
      : Promise.resolve({ jobs: [] }),
    env.CACHE_LEDGER
      ? env.CACHE_LEDGER.getByName("ledger")
          .stats()
          .catch(() => null)
      : Promise.resolve(null),
  ]);

  const meshPayload = nodesRaw as {
    nodes?: FleetNodeRaw[];
    containers?: Array<{
      workspaceId?: string;
      instanceId?: string;
      activeSessions?: number;
      totalJobs?: number;
      lastSeenAt?: string;
    }>;
  };
  const nodes = meshPayload.nodes ?? [];
  const containers = meshPayload.containers ?? [];
  const jobs = (jobsRaw as { jobs?: JobRecord[] }).jobs ?? [];

  const onlineNodes = nodes.filter((n) => n.online);
  const totalCores = onlineNodes.reduce(
    (sum, n) => sum + Math.max(0, n.capabilities?.cpu_cores ?? 0),
    0,
  );
  const totalLoad = onlineNodes.reduce(
    (sum, n) => sum + Math.max(0, n.telemetry?.load_avg_1m ?? 0),
    0,
  );
  const totalRamMb = onlineNodes.reduce(
    (sum, n) => sum + Math.max(0, n.capabilities?.total_memory_mb ?? 0),
    0,
  );
  const activeMeshJobs = onlineNodes.reduce(
    (sum, n) => sum + Math.max(0, n.telemetry?.active_jobs ?? 0),
    0,
  );
  const activeCloudSessions = containers.reduce(
    (sum, c) => sum + Math.max(0, c.activeSessions ?? 0),
    0,
  );
  const runningTaskJobs = jobs.filter((j) => j.status === "working").length;

  return {
    now: new Date().toISOString(),
    origin,
    fleet: {
      totalNodes: nodes.length,
      onlineNodes: onlineNodes.length,
      totalCores,
      totalRamMb,
      activeMeshJobs,
      activeCloudSessions,
      clusterLoadRatio:
        totalCores > 0 ? Math.round((totalLoad / totalCores) * 1000) / 1000 : 0,
    },
    runningTaskJobs,
    nodes,
    containers,
    jobs,
    builds,
    buildStats,
    config,
    cacheStats,
    mcpTools: getMcpToolDescriptors(),
  };
}

export async function handleControlApiRequest(
  request: Request,
  env: WorkerEnv,
  url: URL,
): Promise<Response> {
  const path = url.pathname;

  if (path === "/api/control/overview" && request.method === "GET") {
    const overview = await buildControlOverview(env, url.origin);
    return Response.json(overview);
  }

  if (path === "/api/control/config") {
    if (request.method === "GET") {
      const config = await getClusterConfig(env.KEYSTONE);
      return Response.json({ config });
    }
    if (request.method === "PUT" || request.method === "PATCH") {
      let body: Record<string, unknown>;
      try {
        body = (await request.json()) as Record<string, unknown>;
      } catch {
        return Response.json({ error: "invalid JSON body" }, { status: 400 });
      }
      const patch: ClusterConfigPatch = {};
      if (typeof body.clusterOverflowRatio === "number") {
        patch.clusterOverflowRatio = body.clusterOverflowRatio;
      }
      if (typeof body.nodeOverloadRatio === "number") {
        patch.nodeOverloadRatio = body.nodeOverloadRatio;
      }
      if (typeof body.warmMaxLoadRatio === "number") {
        patch.warmMaxLoadRatio = body.warmMaxLoadRatio;
      }
      if (typeof body.allowCloudOverflow === "boolean") {
        patch.allowCloudOverflow = body.allowCloudOverflow;
      }
      if (body.maxCloudContainers === null || typeof body.maxCloudContainers === "number") {
        patch.maxCloudContainers = body.maxCloudContainers;
      }
      if (typeof body.maxJobTimeoutSecs === "number") {
        patch.maxJobTimeoutSecs = body.maxJobTimeoutSecs;
      }
      if (body.defaultCloudImage === "rust-stable" || body.defaultCloudImage === "bun-vite") {
        patch.defaultCloudImage = body.defaultCloudImage;
      }
      const config = await setClusterConfig(env.KEYSTONE, patch);
      return Response.json({ ok: true, config });
    }
    return new Response("method not allowed", { status: 405 });
  }

  if (path === "/api/control/route-preview" && request.method === "POST") {
    if (!env.MESH_HUB) {
      return Response.json({ error: "mesh hub unavailable" }, { status: 503 });
    }
    return env.MESH_HUB.getByName("global").fetch(
      new Request("http://mesh/mesh/route-preview", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: request.body,
      }),
    );
  }

  if (path.startsWith("/api/control/jobs/")) {
    if (!env.JOB_HUB) {
      return Response.json({ error: "job hub unavailable" }, { status: 503 });
    }
    const rest = path.slice("/api/control/jobs/".length);
    const hub = env.JOB_HUB.getByName("global");

    if (rest.endsWith("/logs") && request.method === "GET") {
      const jobId = rest.slice(0, -"/logs".length);
      const qs = url.searchParams.toString();
      return hub.fetch(
        `http://jobs/internal/jobs/${encodeURIComponent(jobId)}/logs${qs ? `?${qs}` : ""}`,
      );
    }
    if (rest.endsWith("/cancel") && request.method === "POST") {
      const jobId = rest.slice(0, -"/cancel".length);
      return hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(jobId)}/cancel`, {
        method: "POST",
      });
    }
    if (request.method === "GET" && rest.length > 0 && !rest.includes("/")) {
      const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(rest)}`);
      if (!res.ok) return res;
      const job = (await res.json()) as JobRecord;
      const { artifacts } = await hydrateJobArtifacts(env, url.origin, job.artifacts);
      return Response.json({ ...job, artifacts });
    }
    return new Response("not found", { status: 404 });
  }

  return new Response("not found", { status: 404 });
}
