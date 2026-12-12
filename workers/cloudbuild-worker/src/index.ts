import { authorizeRequest } from "./auth.ts";
import { BuildBox, type WorkerEnv } from "./build-box.ts";
import { handleMcpRequest } from "./mcp.ts";

export { BuildBox };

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
        keystone: Boolean(env.KEYSTONE),
      });
    }

    const isWs = url.pathname === "/ws";
    const isMcp = url.pathname === "/mcp";
    const isBazelCache =
      url.pathname.startsWith("/cas/") || url.pathname.startsWith("/ac/");

    if (!isWs && !isMcp && !isBazelCache) {
      return new Response("not found", { status: 404 });
    }

    const auth = await authorizeRequest(request, env);
    if (!auth.ok) {
      return new Response(auth.reason, { status: auth.status });
    }

    if (isMcp) {
      return handleMcpRequest(request, env.KEYSTONE);
    }

    if (isWs) {
      const upgrade = request.headers.get("Upgrade");
      if (!upgrade || upgrade.toLowerCase() !== "websocket") {
        return new Response("expected Upgrade: websocket", { status: 426 });
      }
    }

    const workspaceId = parseWorkspaceId(request.headers.get("X-Cloudbuild-Workspace")) ?? "default";
    const stub = env.BUILD_BOX.getByName(workspaceId);
    return stub.fetch(request);
  },
} satisfies ExportedHandler<WorkerEnv>;
