import {
  getBuildSession,
  getBuildStats,
  listBuilds,
  listWorkspaces,
  type KeystoneServiceRpc,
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
 * Streamable HTTP MCP handler (`POST /mcp`) backed by KeystoneDB.
 *
 * Authentication is enforced by the caller (`src/index.ts`) before this handler runs.
 */
export async function handleMcpRequest(
  request: Request,
  keystone: KeystoneServiceRpc | undefined,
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
        case "list_workspaces": {
          const limit = typeof args.limit === "number" ? args.limit : 50;
          const workspaces = await listWorkspaces(keystone, limit);
          return rpcResult(id, toolJson({ workspaces }));
        }
        case "list_builds": {
          const workspaceId =
            typeof args.workspace_id === "string" && args.workspace_id.length > 0
              ? args.workspace_id
              : undefined;
          const limit = typeof args.limit === "number" ? args.limit : 25;
          const builds = await listBuilds(keystone, {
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
          const build = await getBuildSession(keystone, sessionId);
          return rpcResult(id, toolJson({ found: build !== null, build }));
        }
        case "build_stats": {
          const stats = await getBuildStats(keystone);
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
