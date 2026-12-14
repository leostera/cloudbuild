import { authorizeRequest } from "./auth.ts";
import { BuildBox, type WorkerEnv } from "./build-box.ts";
import { CacheLedger } from "./cache-ledger.ts";
import { handleControlApiRequest } from "./control-api.ts";
import { renderDashboardResponse } from "./dashboard.ts";
import { JobHub } from "./job-hub.ts";
import { EXT_FILES, EXT_TASKS, handleMcpRequest } from "./mcp.ts";
import { MeshHub } from "./mesh-hub.ts";
import {
  handleBazelR2Cache,
  handleSignedDownload,
  handleSyncPackTransfer,
  handleSyncPresign,
  hydrateJobArtifacts,
  type JobRecord,
} from "./r2-storage.ts";
import { handleVfsApiRequest } from "./vfs-api.ts";

export { BuildBox, CacheLedger, JobHub, MeshHub };

const WORKSPACE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export function parseWorkspaceId(raw: string | null): string | null {
  if (!raw || !WORKSPACE_ID_RE.test(raw)) {
    return null;
  }
  return raw;
}

export default {
  async fetch(request: Request, env: WorkerEnv): Promise<Response> {
    const url = new URL(request.url);

    if ((url.pathname === "/health" || url.pathname === "/healthz") && request.method === "GET") {
      return Response.json({
        ok: true,
        service: "cloudbuild-worker",
        protocol_version: 1,
        mcp: true,
        mcp_extensions: [EXT_FILES, EXT_TASKS],
        mesh: Boolean(env.MESH_HUB),
        jobs: Boolean(env.JOB_HUB),
        r2_cas: Boolean(env.ARTIFACTS),
        vfs_ledger: Boolean(env.CACHE_LEDGER),
        keystone: Boolean(env.KEYSTONE),
      });
    }

    if (url.pathname === "/api/health" && request.method === "GET") {
      return new Response("ok\n", { status: 200 });
    }

    // Self-authenticating presigned R2 pack transfer URLs (PUT/GET verified by HMAC token + expiry).
    if (url.pathname.startsWith("/sync/packs/")) {
      const token = url.pathname.slice("/sync/packs/".length);
      return handleSyncPackTransfer(request, env, token);
    }

    const isDashboard =
      request.method === "GET" &&
      (url.pathname === "/" ||
        url.pathname === "/ui" ||
        url.pathname.startsWith("/ui/") ||
        url.pathname === "/nodes" ||
        url.pathname === "/cache" ||
        url.pathname === "/settings" ||
        url.pathname === "/mcp-info" ||
        url.pathname.startsWith("/assets/") ||
        url.pathname.startsWith("/fonts/") ||
        url.pathname === "/favicon.svg");
    const isControlApi = url.pathname.startsWith("/api/control/");
    const isVfsApi = !isControlApi && url.pathname.startsWith("/api/");
    const isWs = url.pathname === "/ws";
    const isSyncPresign = url.pathname === "/sync/presign";
    const isMcp = url.pathname === "/mcp";
    const isMcpUpload = url.pathname.startsWith("/mcp/uploads/");
    const isMcpDownload = url.pathname.startsWith("/mcp/downloads/");
    const isJobs = url.pathname === "/jobs" || url.pathname.startsWith("/jobs/");
    const isMesh =
      url.pathname === "/mesh/agent" ||
      url.pathname === "/mesh/nodes" ||
      url.pathname === "/mesh/probe" ||
      url.pathname === "/mesh/route-preview" ||
      url.pathname.startsWith("/mesh/session/");
    const isBazelCache =
      url.pathname.startsWith("/cas/") || url.pathname.startsWith("/ac/");

    if (
      !isDashboard &&
      !isControlApi &&
      !isVfsApi &&
      !isWs &&
      !isSyncPresign &&
      !isMcp &&
      !isMcpUpload &&
      !isMcpDownload &&
      !isJobs &&
      !isMesh &&
      !isBazelCache
    ) {
      return new Response("not found", { status: 404 });
    }

    const auth = await authorizeRequest(request, env);
    if (!auth.ok) {
      return new Response(auth.reason, { status: auth.status });
    }

    if (isDashboard) {
      if (env.ASSETS) {
        const res = await env.ASSETS.fetch(request);
        if (res.status === 404 && !url.pathname.includes(".")) {
          return env.ASSETS.fetch(new Request(new URL("/index.html", url), request));
        }
        return res;
      }
      return renderDashboardResponse(request, env);
    }

    if (isControlApi) {
      return handleControlApiRequest(request, env, url);
    }

    if (isVfsApi) {
      return handleVfsApiRequest(request, env, url.pathname);
    }

    if (isSyncPresign) {
      return handleSyncPresign(request, env, url.origin);
    }

    if (isMcp) {
      return handleMcpRequest(request, env);
    }

    if (isMcpUpload) {
      if (!env.JOB_HUB) {
        return new Response("job hub unavailable", { status: 503 });
      }
      const token = url.pathname.slice("/mcp/uploads/".length);
      const hub = env.JOB_HUB.getByName("global");
      return hub.fetch(
        new Request(`http://jobs/internal/uploads/put/${encodeURIComponent(token)}`, {
          method: request.method,
          headers: request.headers,
          body: request.body,
        }),
      );
    }

    if (isMcpDownload) {
      const token = url.pathname.slice("/mcp/downloads/".length);
      return handleSignedDownload(request, env, token);
    }

    if (isJobs) {
      if (!env.JOB_HUB) {
        return new Response("job hub unavailable", { status: 503 });
      }
      const hub = env.JOB_HUB.getByName("global");
      if (url.pathname === "/jobs" && request.method === "POST") {
        const res = await hub.fetch("http://jobs/internal/jobs/submit", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: request.body,
        });
        if (!res.ok) return res;
        const job = (await res.json()) as JobRecord;
        const { artifacts } = await hydrateJobArtifacts(env, url.origin, job.artifacts);
        return Response.json({ ...job, artifacts }, { status: job.status === "working" ? 202 : 200 });
      }
      if (url.pathname === "/jobs" && request.method === "GET") {
        const limit = url.searchParams.get("limit") ?? "25";
        return hub.fetch(`http://jobs/internal/jobs?limit=${encodeURIComponent(limit)}`);
      }
      if (url.pathname.startsWith("/jobs/")) {
        const rest = url.pathname.slice("/jobs/".length);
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
        if (request.method === "GET") {
          const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(rest)}`);
          if (!res.ok) return res;
          const job = (await res.json()) as JobRecord;
          const { artifacts } = await hydrateJobArtifacts(env, url.origin, job.artifacts);
          return Response.json({ ...job, artifacts });
        }
      }
      return new Response("method not allowed", { status: 405 });
    }

    if (isBazelCache && env.ARTIFACTS) {
      return handleBazelR2Cache(request, env);
    }

    if (isMesh) {
      if (!env.MESH_HUB) {
        return new Response("mesh hub unavailable", { status: 503 });
      }
      const hub = env.MESH_HUB.getByName("global");
      return hub.fetch(request);
    }

    if (isWs) {
      const upgrade = request.headers.get("Upgrade");
      if (!upgrade || upgrade.toLowerCase() !== "websocket") {
        return new Response("expected Upgrade: websocket", { status: 426 });
      }
      if (env.MESH_HUB) {
        const hub = env.MESH_HUB.getByName("global");
        return hub.fetch(request);
      }
    }

    const workspaceId = parseWorkspaceId(request.headers.get("X-Cloudbuild-Workspace")) ?? "default";
    const stub = env.BUILD_BOX.getByName(workspaceId);
    return stub.fetch(request);
  },
} satisfies ExportedHandler<WorkerEnv>;
