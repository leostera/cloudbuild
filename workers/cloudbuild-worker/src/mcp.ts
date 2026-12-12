import type { WorkerEnv } from "./build-box.ts";
import {
  getBuildSession,
  getBuildStats,
  getMeshNode,
  listBuilds,
  listMeshNodes,
  listWorkspaces,
} from "./metadata.ts";

const MCP_PROTOCOL_VERSION = "2025-03-26";

interface JsonRpcReq {
  jsonrpc?: string;
  id?: string | number | null;
  method?: string;
  params?: Record<string, unknown>;
}

const TOOLS = [
  {
    name: "list_nodes",
    description:
      "List all registered mesh build machines (online and offline), with OS, arch, GPUs, capability tags (e.g. ios-signing, gpu), free RAM, load, active jobs, and warm workspaces.",
    inputSchema: {
      type: "object",
      properties: {},
    },
  },
  {
    name: "get_node",
    description: "Inspect live capabilities and telemetry for a single mesh node by node_id.",
    inputSchema: {
      type: "object",
      required: ["node_id"],
      properties: {
        node_id: { type: "string" },
      },
    },
  },
  {
    name: "route_preview",
    description:
      "Dry-run the mesh constraint router to see which machine (or Cloudflare Container fallback) would handle a build and why.",
    inputSchema: {
      type: "object",
      properties: {
        workspace_id: { type: "string", default: "default" },
        node: { type: "string", description: "Optional pinned node_id" },
        require_tags: {
          type: "array",
          items: { type: "string" },
          description: "Required capability tags or toolchains (e.g. ['ios-signing', 'xcode'])",
        },
        os: { type: "string", enum: ["linux", "macos", "windows"] },
        arch: { type: "string", enum: ["x86_64", "aarch64"] },
        gpu: { type: "boolean" },
        min_memory_mb: { type: "integer" },
        fallback: { type: "string", enum: ["container", "none"], default: "container" },
      },
    },
  },
  {
    name: "list_workspaces",
    description:
      "List all remote build workspaces tracked in KeystoneDB, including container image, instance size, build count, and last snapshot timestamp.",
    inputSchema: {
      type: "object",
      properties: {
        limit: { type: "integer", minimum: 1, maximum: 100, default: 50 },
      },
    },
  },
  {
    name: "list_builds",
    description:
      "List recent remote build sessions (newest first), optionally filtered to one workspace_id.",
    inputSchema: {
      type: "object",
      properties: {
        workspace_id: {
          type: "string",
          description: "Optional workspace_id to filter builds for a single repository.",
        },
        limit: { type: "integer", minimum: 1, maximum: 100, default: 25 },
      },
    },
  },
  {
    name: "get_build",
    description: "Fetch metadata for a single build session by session_id.",
    inputSchema: {
      type: "object",
      required: ["session_id"],
      properties: {
        session_id: { type: "string" },
      },
    },
  },
  {
    name: "build_stats",
    description:
      "Return exact workspace and build counts stored in KeystoneDB plus active workspace summaries.",
    inputSchema: {
      type: "object",
      properties: {},
    },
  },
] as const;

function rpcResult(id: string | number | null, result: unknown): Response {
  return Response.json({ jsonrpc: "2.0", id, result });
}

function rpcError(id: string | number | null, code: number, message: string, status = 200): Response {
  return Response.json({ jsonrpc: "2.0", id, error: { code, message } }, { status });
}

function toolJson(data: unknown) {
  return {
    content: [{ type: "text", text: JSON.stringify(data, null, 2) }],
    structuredContent: data,
  };
}

/**
 * Streamable HTTP MCP handler (`POST /mcp`) backed by MeshHub + KeystoneDB.
 *
 * Authentication is enforced by the caller (`src/index.ts`) before this handler runs.
 */
export async function handleMcpRequest(
  request: Request,
  env: Pick<WorkerEnv, "KEYSTONE" | "MESH_HUB">,
): Promise<Response> {
  if (request.method === "GET") {
    return Response.json({
      name: "cloudbuild-mcp",
      version: "0.1.0",
      protocolVersion: MCP_PROTOCOL_VERSION,
      tools: TOOLS.map((t) => t.name),
    });
  }

  if (request.method !== "POST") {
    return new Response("method not allowed", { status: 405 });
  }

  let body: JsonRpcReq;
  try {
    body = (await request.json()) as JsonRpcReq;
  } catch {
    return rpcError(null, -32700, "parse error", 400);
  }

  const id = body.id ?? null;
  const method = body.method;

  if (!method) {
    return rpcError(id, -32600, "invalid request: missing method", 400);
  }

  if (method === "notifications/initialized" || method.startsWith("notifications/")) {
    return new Response(null, { status: 202 });
  }

  if (method === "initialize") {
    return rpcResult(id, {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: { tools: {} },
      serverInfo: { name: "cloudbuild", version: "0.1.0" },
    });
  }

  if (method === "ping") {
    return rpcResult(id, {});
  }

  if (method === "tools/list") {
    return rpcResult(id, { tools: TOOLS });
  }

  if (method === "tools/call") {
    const params = body.params ?? {};
    const toolName = typeof params.name === "string" ? params.name : "";
    const args =
      params.arguments && typeof params.arguments === "object"
        ? (params.arguments as Record<string, unknown>)
        : {};

    try {
      switch (toolName) {
        case "list_nodes": {
          if (env.MESH_HUB) {
            const hub = env.MESH_HUB.getByName("global");
            const res = await hub.fetch("http://mesh/mesh/nodes");
            const data = (await res.json()) as { nodes: unknown[] };
            return rpcResult(id, toolJson(data));
          }
          const stored = await listMeshNodes(env.KEYSTONE, 100);
          return rpcResult(id, toolJson({ nodes: stored }));
        }
        case "get_node": {
          const nodeId = typeof args.node_id === "string" ? args.node_id : "";
          if (!nodeId) {
            return rpcError(id, -32602, "missing required parameter: node_id");
          }
          if (env.MESH_HUB) {
            const hub = env.MESH_HUB.getByName("global");
            const res = await hub.fetch("http://mesh/mesh/nodes");
            const data = (await res.json()) as { nodes: Array<{ node_id: string }> };
            const found = data.nodes.find((n) => n.node_id === nodeId) ?? null;
            return rpcResult(id, toolJson({ found: found !== null, node: found }));
          }
          const node = await getMeshNode(env.KEYSTONE, nodeId);
          return rpcResult(id, toolJson({ found: node !== null, node }));
        }
        case "route_preview": {
          if (!env.MESH_HUB) {
            return rpcError(id, -32603, "mesh hub binding unavailable");
          }
          const hub = env.MESH_HUB.getByName("global");
          const res = await hub.fetch("http://mesh/mesh/route-preview", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(args),
          });
          const data = await res.json();
          return rpcResult(id, toolJson(data));
        }
        case "list_workspaces": {
          const limit = typeof args.limit === "number" ? args.limit : 50;
          const workspaces = await listWorkspaces(env.KEYSTONE, limit);
          return rpcResult(id, toolJson({ workspaces }));
        }
        case "list_builds": {
          const workspaceId =
            typeof args.workspace_id === "string" && args.workspace_id.length > 0
              ? args.workspace_id
              : undefined;
          const limit = typeof args.limit === "number" ? args.limit : 25;
          const builds = await listBuilds(env.KEYSTONE, {
            ...(workspaceId !== undefined ? { workspaceId } : {}),
            limit,
          });
          return rpcResult(id, toolJson({ builds }));
        }
        case "get_build": {
          const sessionId = typeof args.session_id === "string" ? args.session_id : "";
          if (!sessionId) {
            return rpcError(id, -32602, "missing required parameter: session_id");
          }
          const build = await getBuildSession(env.KEYSTONE, sessionId);
          return rpcResult(id, toolJson({ found: build !== null, build }));
        }
        case "build_stats": {
          const stats = await getBuildStats(env.KEYSTONE);
          return rpcResult(id, toolJson(stats));
        }
        default:
          return rpcError(id, -32602, `unknown tool: ${toolName}`);
      }
    } catch (err) {
      return rpcError(id, -32603, err instanceof Error ? err.message : String(err));
    }
  }

  return rpcError(id, -32601, `method not found: ${method}`);
}
