import { authorizeRequest } from "./auth.ts";
import { BuildBox, type WorkerEnv } from "./build-box.ts";
import { handleMcpRequest } from "./mcp.ts";
import { MeshHub } from "./mesh-hub.ts";

export { BuildBox, MeshHub };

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

    if (url.pathname === "/health" && request.method === "GET") {
      return Response.json({
        ok: true,
        service: "cloudbuild-worker",
        protocol_version: 1,
        mcp: true,
        mesh: Boolean(env.MESH_HUB),
        keystone: Boolean(env.KEYSTONE),
      });
    }

    const isWs = url.pathname === "/ws";
    const isMcp = url.pathname === "/mcp";
    const isMesh =
      url.pathname === "/mesh/agent" ||
      url.pathname === "/mesh/nodes" ||
      url.pathname === "/mesh/route-preview" ||
      url.pathname.startsWith("/mesh/session/");
    const isBazelCache =
      url.pathname.startsWith("/cas/") || url.pathname.startsWith("/ac/");

    if (!isWs && !isMcp && !isMesh && !isBazelCache) {
      return new Response("not found", { status: 404 });
    }

    const auth = await authorizeRequest(request, env);
    if (!auth.ok) {
      return new Response(auth.reason, { status: auth.status });
    }

    if (isMcp) {
      return handleMcpRequest(request, env);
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
      // Route client build sessions through MeshHub when available; MeshHub picks the best
      // online agent matching constraints or bursts transparently to BuildBox Containers.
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
