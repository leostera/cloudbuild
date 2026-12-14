import type { WorkerEnv } from "./build-box.ts";
import {
  getBuildSession,
  getBuildStats,
  getClusterConfig,
  getMeshNode,
  listBuilds,
  listMeshNodes,
  listWorkspaces,
  setClusterConfig,
  type ClusterConfigPatch,
} from "./metadata.ts";
import {
  decodeBase64Strict,
  hydrateJobArtifacts,
  MAX_INLINE_BYTES,
  MAX_UPLOAD_BYTES,
  sha256Base64Url,
  type JobRecord,
  type SubmitJobInput,
} from "./r2-storage.ts";

const MCP_PROTOCOL_VERSION = "2025-03-26";
export const EXT_FILES = "io.modelcontextprotocol/files";
export const EXT_TASKS = "io.modelcontextprotocol/tasks";
const ERR_MISSING_CAPABILITY = -32021;

interface JsonRpcReq {
  jsonrpc?: string;
  id?: string | number | null;
  method?: string;
  params?: Record<string, unknown>;
}

interface ClientExtCaps {
  filesDeclared: boolean;
  filesUpload: boolean;
  filesDownload: boolean;
  tasks: boolean;
}

interface McpFileInput {
  id: string;
  name?: string;
  mimeType: string;
  size: number;
  digest?: { algorithm: "sha-256"; value: string };
  data?: string;
}

function parseClientCaps(params: Record<string, unknown> | undefined): ClientExtCaps {
  const meta =
    params?._meta && typeof params._meta === "object"
      ? (params._meta as Record<string, unknown>)
      : undefined;
  const cc =
    meta?.["io.modelcontextprotocol/clientCapabilities"] &&
    typeof meta["io.modelcontextprotocol/clientCapabilities"] === "object"
      ? (meta["io.modelcontextprotocol/clientCapabilities"] as Record<string, unknown>)
      : undefined;
  const exts =
    cc?.extensions && typeof cc.extensions === "object"
      ? (cc.extensions as Record<string, unknown>)
      : undefined;

  const filesExt = exts?.[EXT_FILES];
  const filesObj =
    filesExt && typeof filesExt === "object" ? (filesExt as Record<string, unknown>) : null;
  const tasksExt = exts?.[EXT_TASKS];

  return {
    filesDeclared: filesObj !== null,
    filesUpload: Boolean(filesObj && "upload" in filesObj && filesObj.upload !== null && filesObj.upload !== false),
    filesDownload: Boolean(
      filesObj && "download" in filesObj && filesObj.download !== null && filesObj.download !== false,
    ),
    tasks: tasksExt !== undefined && tasksExt !== null && tasksExt !== false,
  };
}

function serverCapabilities() {
  return {
    tools: {},
    extensions: {
      [EXT_FILES]: {
        upload: {},
        maxInlineBytes: MAX_INLINE_BYTES,
      },
      [EXT_TASKS]: {},
    },
  };
}

function buildToolList(includeXmcpFile: boolean) {
  const cloudbuildRunProps: Record<string, unknown> = {
    command: {
      type: "array",
      items: { type: "string" },
      minItems: 1,
      description: "Command argv to execute remotely, e.g. ['cargo', 'test'] or ['sh', '-c', '...'].",
    },
    workspace_id: {
      type: "string",
      description: "Optional persistent workspace ID ([a-z0-9][a-z0-9_-]{0,63}). Omit for isolated ephemeral run.",
    },
    os: { type: "string", enum: ["linux", "macos", "windows"] },
    arch: { type: "string", enum: ["x86_64", "aarch64"] },
    gpu: { type: "boolean" },
    require_tags: {
      type: "array",
      items: { type: "string" },
      description: "Required capability tags (e.g. ['ios-signing'], ['cuda']).",
    },
    node: { type: "string", description: "Pin execution to a specific mesh node_id." },
    min_memory_mb: { type: "integer" },
    fallback: { type: "string", enum: ["container", "none"], default: "container" },
    image: { type: "string", description: "Cloudflare Container image when bursting (rust-stable | bun-vite)." },
    env: { type: "object", additionalProperties: { type: "string" } },
    cwd: { type: "string", description: "Optional workspace-relative working directory." },
    files: {
      type: "object",
      additionalProperties: { type: "string" },
      description: "Small inline workspace files as { relativePath: utf8Content }.",
    },
    git: {
      type: "object",
      required: ["url"],
      properties: {
        url: { type: "string" },
        ref: { type: "string" },
      },
      description: "Optional git repository + ref to clone/checkout before running.",
    },
    input_artifact_id: {
      type: "string",
      description: "Artifact ID returned by create_upload (tar.gz / tar / zip) to unpack into the workspace.",
    },
    artifact_dirs: {
      type: "array",
      items: { type: "string" },
      description: "Workspace-relative directories to capture and store in R2 CAS (e.g. ['dist']).",
    },
    delete_after_job: {
      type: "boolean",
      default: true,
      description: "Delete ephemeral input archive from R2 as soon as the job terminates.",
    },
    wait_ms: {
      type: "integer",
      minimum: 0,
      maximum: 25000,
      description: "Optional ms to wait for completion before returning a running job/task handle.",
    },
  };

  // SEP-3635 Backward Compatibility: expose `x-mcp-file` argument to clients declaring `io.modelcontextprotocol/files`.
  if (includeXmcpFile) {
    cloudbuildRunProps.archive = {
      type: "object",
      "x-mcp-file": {
        accept: [
          "application/gzip",
          "application/zstd",
          "application/zip",
          "application/x-tar",
          "application/octet-stream",
        ],
        maxSize: MAX_UPLOAD_BYTES,
      },
      properties: {
        id: { type: "string", minLength: 1, maxLength: 128 },
        name: { type: "string" },
        mimeType: { type: "string" },
        size: { type: "integer", minimum: 0 },
        digest: {
          type: "object",
          properties: {
            algorithm: { const: "sha-256" },
            value: { type: "string" },
          },
          required: ["algorithm", "value"],
        },
        data: { type: "string" },
      },
      required: ["id", "mimeType", "size"],
      description: "Workspace archive (.tar.gz / .zip) transferred via io.modelcontextprotocol/files.",
    };
  }

  return [
    {
      name: "cloudbuild_run",
      description:
        "Run a remote command or build task on your CloudBuild mesh (mac-01, linux_01, win_01) or elastic Cloudflare Containers, with optional inputs (inline files, git repo, uploaded R2 archive), live log capture, and R2 CAS output artifacts. Supports io.modelcontextprotocol/files and io.modelcontextprotocol/tasks.",
      inputSchema: {
        type: "object",
        required: ["command"],
        properties: cloudbuildRunProps,
      },
    },
    {
      name: "create_upload",
      description:
        "Mint a short-lived R2 upload target (presigned URL or streaming upload URL) for staging a private repo tarball or large input file before calling cloudbuild_run.",
      inputSchema: {
        type: "object",
        properties: {
          filename: { type: "string", default: "archive.tar.gz" },
          mime_type: { type: "string", default: "application/gzip" },
          expected_size: { type: "integer", minimum: 0 },
          ttl_secs: { type: "integer", minimum: 60, maximum: 3600, default: 900 },
          delete_after_job: { type: "boolean", default: true },
        },
      },
    },
    {
      name: "get_job",
      description:
        "Fetch status, routed node, exit code, log tail, and R2 artifact download links for a job created by cloudbuild_run.",
      inputSchema: {
        type: "object",
        required: ["job_id"],
        properties: {
          job_id: { type: "string" },
        },
      },
    },
    {
      name: "get_job_logs",
      description:
        "Read live or completed stdout/stderr output for a job with byte-offset pagination.",
      inputSchema: {
        type: "object",
        required: ["job_id"],
        properties: {
          job_id: { type: "string" },
          offset: { type: "integer", minimum: 0, default: 0 },
          limit: { type: "integer", minimum: 1024, maximum: 262144, default: 65536 },
        },
      },
    },
    {
      name: "get_artifact",
      description:
        "Fetch an output artifact from a completed job — returns text inline if small and text-like, or a fresh signed R2 download URL.",
      inputSchema: {
        type: "object",
        required: ["job_id", "path"],
        properties: {
          job_id: { type: "string" },
          path: { type: "string" },
          inline_max_bytes: { type: "integer", default: 65536 },
        },
      },
    },
    {
      name: "cancel_job",
      description: "Cooperatively cancel a running cloudbuild_run job and release its node slot.",
      inputSchema: {
        type: "object",
        required: ["job_id"],
        properties: {
          job_id: { type: "string" },
        },
      },
    },
    {
      name: "list_jobs",
      description: "List recent remote jobs submitted via cloudbuild_run / REST /jobs (newest first).",
      inputSchema: {
        type: "object",
        properties: {
          limit: { type: "integer", minimum: 1, maximum: 100, default: 25 },
        },
      },
    },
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
    {
      name: "cluster_status",
      description:
        "Return unified CloudBuild control-plane health: online mesh fleet, aggregate cluster CPU load vs overflow threshold, running/recent job counts, live KeystoneDB limits, and VFS/R2 cache summary.",
      inputSchema: {
        type: "object",
        properties: {},
        additionalProperties: false,
      },
    },
    {
      name: "config_get",
      description:
        "Read live KeystoneDB-backed cluster routing & safety limits (clusterOverflowRatio, nodeOverloadRatio, warmMaxLoadRatio, allowCloudOverflow, maxCloudContainers, maxJobTimeoutSecs, defaultCloudImage).",
      inputSchema: {
        type: "object",
        properties: {},
        additionalProperties: false,
      },
    },
    {
      name: "config_set",
      description:
        "Update live KeystoneDB-backed cluster routing & safety limits immediately (set maxCloudContainers to null for unlimited).",
      inputSchema: {
        type: "object",
        properties: {
          clusterOverflowRatio: { type: "number", minimum: 0.5, maximum: 1.5 },
          nodeOverloadRatio: { type: "number", minimum: 0.8, maximum: 4.0 },
          warmMaxLoadRatio: { type: "number", minimum: 0.0, maximum: 1.0 },
          allowCloudOverflow: { type: "boolean" },
          maxCloudContainers: { anyOf: [{ type: "integer", minimum: 1, maximum: 256 }, { type: "null" }] },
          maxJobTimeoutSecs: { type: "integer", minimum: 30, maximum: 14400 },
          defaultCloudImage: { type: "string", enum: ["rust-stable", "bun-vite"] },
        },
        additionalProperties: false,
      },
    },
  ];
}

export function getMcpToolDescriptors(): ReadonlyArray<{ name: string; description: string }> {
  return buildToolList(false).map((t) => ({ name: t.name, description: t.description }));
}

function rpcResult(id: string | number | null, result: unknown): Response {
  return Response.json({ jsonrpc: "2.0", id, result });
}

function rpcError(
  id: string | number | null,
  code: number,
  message: string,
  status = 200,
  data?: unknown,
): Response {
  return Response.json(
    {
      jsonrpc: "2.0",
      id,
      error: {
        code,
        message,
        ...(data !== undefined ? { data } : {}),
      },
    },
    { status },
  );
}

function toolJson(data: unknown, opts?: { isError?: boolean; meta?: Record<string, unknown> }) {
  return {
    resultType: "complete" as const,
    content: [{ type: "text", text: JSON.stringify(data, null, 2) }],
    structuredContent: data,
    ...(opts?.isError ? { isError: true } : {}),
    ...(opts?.meta ? { _meta: opts.meta } : {}),
  };
}

function toolError(message: string) {
  return {
    resultType: "complete" as const,
    isError: true,
    content: [{ type: "text", text: message }],
  };
}

function parseMcpFileInput(raw: unknown): McpFileInput | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const o = raw as Record<string, unknown>;
  if (typeof o.id !== "string" || o.id.length === 0 || o.id.length > 128) return null;
  if (typeof o.mimeType !== "string" || o.mimeType.length === 0) return null;
  if (typeof o.size !== "number" || !Number.isInteger(o.size) || o.size < 0) return null;
  let digest: { algorithm: "sha-256"; value: string } | undefined;
  if (o.digest !== undefined) {
    if (!o.digest || typeof o.digest !== "object") return null;
    const d = o.digest as Record<string, unknown>;
    if (d.algorithm !== "sha-256" || typeof d.value !== "string") return null;
    digest = { algorithm: "sha-256", value: d.value };
  }
  if ("data" in o && o.data !== undefined && typeof o.data !== "string") {
    // Per SEP-3635: `data: null` is undecodable inline data.
    return {
      id: o.id,
      ...(typeof o.name === "string" ? { name: o.name } : {}),
      mimeType: o.mimeType,
      size: o.size,
      ...(digest ? { digest } : {}),
      data: "\u0000INVALID",
    };
  }
  return {
    id: o.id,
    ...(typeof o.name === "string" ? { name: o.name } : {}),
    mimeType: o.mimeType,
    size: o.size,
    ...(digest ? { digest } : {}),
    ...(typeof o.data === "string" ? { data: o.data } : {}),
  };
}

function jobToTaskFields(job: JobRecord) {
  return {
    taskId: job.job_id,
    status: job.status,
    statusMessage: job.status_message,
    createdAt: job.created_at,
    lastUpdatedAt: job.updated_at,
    ttlMs: job.ttl_ms,
    pollIntervalMs: job.poll_interval_ms,
  };
}

async function formatJobToolResult(
  env: WorkerEnv,
  origin: string,
  job: JobRecord,
  includeMcpDownloads: boolean,
) {
  const { artifacts, mcpDownloads } = await hydrateJobArtifacts(env, origin, job.artifacts);
  const payload = {
    job_id: job.job_id,
    status: job.status,
    status_message: job.status_message,
    workspace_id: job.workspace_id,
    routed_to: job.routed_to,
    exit_code: job.exit_code,
    duration_ms: job.duration_ms,
    output_tail: job.log_tail,
    log_bytes: job.log_bytes,
    artifacts: includeMcpDownloads
      ? artifacts.map(({ download_url: _omitTargetFromContent, ...rest }) => rest)
      : artifacts,
    ...(job.error ? { error: job.error } : {}),
  };
  const isError = job.status === "failed" || (job.exit_code !== null && job.exit_code !== 0);
  const meta =
    includeMcpDownloads && mcpDownloads.length > 0
      ? { [EXT_FILES]: { downloads: mcpDownloads } }
      : undefined;
  return toolJson(payload, { isError, ...(meta ? { meta } : {}) });
}

function derivePrincipal(request: Request): string {
  const cfId = request.headers.get("CF-Access-Client-Id");
  const cfEmail = request.headers.get("Cf-Access-Authenticated-User-Email");
  if (cfEmail) return `access:${cfEmail}`;
  if (cfId) return `service:${cfId}`;
  return "bearer";
}

/**
 * Streamable HTTP MCP handler (`POST /mcp`) backed by JobHub + R2 + MeshHub + KeystoneDB.
 *
 * Implements:
 * - `io.modelcontextprotocol/files` (SEP-3635): `x-mcp-file`, `upload_required`, 5-step retry, `_meta.downloads`
 * - `io.modelcontextprotocol/tasks` (SEP-2663): server-directed `resultType: "task"`, `tasks/get`, `tasks/cancel`, `tasks/update`
 * - Plain `tools/call` fallback (`create_upload`, `cloudbuild_run`, `get_job`, `get_job_logs`, `get_artifact`, `cancel_job`)
 *
 * Authentication is enforced by the caller (`src/index.ts`) before this handler runs.
 */
export async function handleMcpRequest(request: Request, env: WorkerEnv): Promise<Response> {
  const url = new URL(request.url);
  const origin = url.origin;

  if (request.method === "GET") {
    return Response.json({
      name: "cloudbuild-mcp",
      version: "0.2.0",
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: serverCapabilities(),
      tools: buildToolList(true).map((t) => t.name),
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
  const params = body.params ?? {};

  if (!method) {
    return rpcError(id, -32600, "invalid request: missing method", 400);
  }

  if (method === "notifications/initialized" || method.startsWith("notifications/")) {
    return new Response(null, { status: 202 });
  }

  if (method === "initialize" || method === "server/discover") {
    return rpcResult(id, {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: serverCapabilities(),
      serverInfo: { name: "cloudbuild", version: "0.2.0" },
    });
  }

  if (method === "ping") {
    return rpcResult(id, {});
  }

  const clientCaps = parseClientCaps(params);

  if (method === "tools/list") {
    return rpcResult(id, { tools: buildToolList(clientCaps.filesDeclared) });
  }

  // --- SEP-2663: `io.modelcontextprotocol/tasks` protocol methods ---

  if (method === "tasks/get") {
    const taskId = typeof params.taskId === "string" ? params.taskId : "";
    if (!taskId) return rpcError(id, -32602, "missing required parameter: taskId");
    if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");

    const hub = env.JOB_HUB.getByName("global");
    const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(taskId)}`);
    if (res.status === 404) {
      return rpcError(id, -32602, `unknown taskId: ${taskId}`);
    }
    const job = (await res.json()) as JobRecord;
    const base = {
      resultType: "complete" as const,
      ...jobToTaskFields(job),
    };

    if (job.status === "completed") {
      const toolRes = await formatJobToolResult(env, origin, job, clientCaps.filesDownload);
      return rpcResult(id, { ...base, result: toolRes });
    }
    if (job.status === "failed") {
      return rpcResult(id, {
        ...base,
        error: job.error ?? { code: -32603, message: job.status_message },
      });
    }
    return rpcResult(id, base);
  }

  if (method === "tasks/cancel") {
    const taskId = typeof params.taskId === "string" ? params.taskId : "";
    if (!taskId) return rpcError(id, -32602, "missing required parameter: taskId");
    if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");

    const hub = env.JOB_HUB.getByName("global");
    const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(taskId)}/cancel`, {
      method: "POST",
    });
    if (res.status === 404) {
      return rpcError(id, -32602, `unknown taskId: ${taskId}`);
    }
    return rpcResult(id, { resultType: "complete" });
  }

  if (method === "tasks/update") {
    const taskId = typeof params.taskId === "string" ? params.taskId : "";
    if (!taskId) return rpcError(id, -32602, "missing required parameter: taskId");
    if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");

    const hub = env.JOB_HUB.getByName("global");
    const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(taskId)}`);
    if (res.status === 404) {
      return rpcError(id, -32602, `unknown taskId: ${taskId}`);
    }
    return rpcResult(id, { resultType: "complete" });
  }

  // --- Standard `tools/call` ---

  if (method === "tools/call") {
    const toolName = typeof params.name === "string" ? params.name : "";
    const args =
      params.arguments && typeof params.arguments === "object"
        ? (params.arguments as Record<string, unknown>)
        : {};
    const requestState = typeof params.requestState === "string" ? params.requestState : undefined;

    try {
      switch (toolName) {
        case "create_upload": {
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch("http://jobs/internal/uploads/create", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              origin,
              filename: typeof args.filename === "string" ? args.filename : "archive.tar.gz",
              mime_type: typeof args.mime_type === "string" ? args.mime_type : undefined,
              expected_size: typeof args.expected_size === "number" ? args.expected_size : null,
              ttl_secs: typeof args.ttl_secs === "number" ? args.ttl_secs : undefined,
              ephemeral: typeof args.delete_after_job === "boolean" ? args.delete_after_job : true,
            }),
          });
          const data = await res.json();
          if (!res.ok) return rpcResult(id, toolError(JSON.stringify(data)));
          return rpcResult(id, toolJson(data));
        }

        case "cloudbuild_run": {
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const command = Array.isArray(args.command)
            ? args.command.filter((x): x is string => typeof x === "string")
            : [];
          if (command.length === 0) {
            return rpcError(id, -32602, "missing required parameter: command (non-empty string[])");
          }

          const hub = env.JOB_HUB.getByName("global");
          const principal = derivePrincipal(request);
          let resolvedInputUploadId =
            typeof args.input_artifact_id === "string" && args.input_artifact_id.length > 0
              ? args.input_artifact_id
              : undefined;

          // --- SEP-3635 `x-mcp-file` handling on `archive` ---
          if ("archive" in args && args.archive !== undefined) {
            const fileInput = parseMcpFileInput(args.archive);
            if (!fileInput) {
              return rpcResult(id, toolError("invalid archive FileInput object"));
            }
            if (fileInput.size > MAX_UPLOAD_BYTES) {
              return rpcResult(
                id,
                toolError(`archive exceeds maxSize (${MAX_UPLOAD_BYTES} bytes)`),
              );
            }

            if (requestState) {
              // Retry answering upload_required: execute normative 5-step sequence in JobHub DO.
              const verifyRes = await hub.fetch("http://jobs/internal/request-state/verify", {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify({
                  request_state: requestState,
                  tool_name: toolName,
                  arguments: args,
                  principal,
                  ...(fileInput.digest
                    ? { expected_digests: { [fileInput.id]: fileInput.digest.value } }
                    : {}),
                }),
              });
              const verdict = (await verifyRes.json()) as
                | { ok: true; file_uploads: Record<string, string> }
                | { ok: false; kind: "invalid_params" | "unconfirmed"; message: string };
              if (!verdict.ok) {
                if (verdict.kind === "invalid_params") {
                  return rpcError(id, -32602, verdict.message);
                }
                return rpcResult(id, toolError(verdict.message));
              }
              resolvedInputUploadId = verdict.file_uploads[fileInput.id];
            } else if (fileInput.data !== undefined) {
              // Inline transfer (SEP-3635): decode, verify size & optional sha-256.
              if (fileInput.data === "\u0000INVALID") {
                return rpcResult(id, toolError("invalid inline data (null or non-string)"));
              }
              const bytes = decodeBase64Strict(fileInput.data);
              if (!bytes) {
                return rpcResult(id, toolError("undecodable base64 inline data"));
              }
              if (bytes.byteLength > MAX_INLINE_BYTES) {
                return rpcResult(
                  id,
                  toolError(`inline data exceeds maxInlineBytes (${MAX_INLINE_BYTES})`),
                );
              }
              if (bytes.byteLength !== fileInput.size) {
                return rpcResult(
                  id,
                  toolError(`inline data size mismatch: declared ${fileInput.size}, decoded ${bytes.byteLength}`),
                );
              }
              if (fileInput.digest) {
                const actualDigest = await sha256Base64Url(bytes);
                if (actualDigest !== fileInput.digest.value) {
                  return rpcResult(id, toolError("inline data sha-256 digest mismatch"));
                }
              }
              if (bytes.byteLength > 0) {
                const inlineRes = await hub.fetch("http://jobs/internal/uploads/inline", {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                    filename: fileInput.name || "archive.tar.gz",
                    mime_type: fileInput.mimeType,
                    data_base64: fileInput.data,
                    ephemeral: typeof args.delete_after_job === "boolean" ? args.delete_after_job : true,
                  }),
                });
                const stored = (await inlineRes.json()) as { artifact_id?: string; error?: string };
                if (!inlineRes.ok || !stored.artifact_id) {
                  return rpcResult(id, toolError(stored.error || "failed to stage inline archive"));
                }
                resolvedInputUploadId = stored.artifact_id;
              }
            } else if (fileInput.size > 0) {
              // Out-of-band upload requested (data omitted, size > 0).
              if (!clientCaps.filesUpload) {
                return rpcError(
                  id,
                  ERR_MISSING_CAPABILITY,
                  "Missing required client capability: io.modelcontextprotocol/files (upload)",
                  200,
                  {
                    requiredCapabilities: {
                      extensions: { [EXT_FILES]: { upload: {} } },
                    },
                  },
                );
              }
              // Pre-check routing constraints before asking client to upload bytes!
              if (env.MESH_HUB) {
                const previewRes = await env.MESH_HUB.getByName("global").fetch(
                  "http://mesh/mesh/route-preview",
                  {
                    method: "POST",
                    headers: { "content-type": "application/json" },
                    body: JSON.stringify({
                      workspace_id: typeof args.workspace_id === "string" ? args.workspace_id : "default",
                      node: typeof args.node === "string" ? args.node : undefined,
                      require_tags: Array.isArray(args.require_tags) ? args.require_tags : undefined,
                      os: typeof args.os === "string" ? args.os : undefined,
                      arch: typeof args.arch === "string" ? args.arch : undefined,
                      gpu: typeof args.gpu === "boolean" ? args.gpu : undefined,
                      min_memory_mb: typeof args.min_memory_mb === "number" ? args.min_memory_mb : undefined,
                      fallback: typeof args.fallback === "string" ? args.fallback : "container",
                    }),
                  },
                );
                const preview = (await previewRes.json()) as { kind?: string; reason?: string };
                if (preview.kind === "rejected") {
                  return rpcResult(id, toolError(`routing rejected before upload: ${preview.reason ?? "no eligible node"}`));
                }
              }

              // Issue `upload_required` BEFORE creating any task (SEP-3635 MUST requirement).
              const reqStateRes = await hub.fetch("http://jobs/internal/request-state/create", {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify({
                  origin,
                  tool_name: toolName,
                  arguments: args,
                  principal,
                  files: [
                    {
                      fileId: fileInput.id,
                      name: fileInput.name,
                      mimeType: fileInput.mimeType,
                      size: fileInput.size,
                      ephemeral: typeof args.delete_after_job === "boolean" ? args.delete_after_job : true,
                    },
                  ],
                }),
              });
              const uploadReq = await reqStateRes.json();
              return rpcResult(id, uploadReq);
            } else if (fileInput.digest) {
              // Empty file with digest: verify empty SHA-256!
              const emptyDigest = await sha256Base64Url(new Uint8Array(0));
              if (emptyDigest !== fileInput.digest.value) {
                return rpcResult(id, toolError("empty file sha-256 digest mismatch"));
              }
            }
          } else if (requestState) {
            return rpcError(id, -32602, "unexpected requestState without file arguments");
          }

          // Default wait_ms: 0ms for tasks-capable clients (immediate task handle unless caller asked to wait),
          // 15_000ms for plain tools clients so quick commands complete in one call!
          const defaultWaitMs = clientCaps.tasks ? 1500 : 15_000;
          const waitMs =
            typeof args.wait_ms === "number" ? args.wait_ms : defaultWaitMs;

          const submitInput: SubmitJobInput = {
            command,
            ...(typeof args.workspace_id === "string" ? { workspace_id: args.workspace_id } : {}),
            ...(args.os === "linux" || args.os === "macos" || args.os === "windows" ? { os: args.os } : {}),
            ...(args.arch === "x86_64" || args.arch === "aarch64" ? { arch: args.arch } : {}),
            ...(typeof args.gpu === "boolean" ? { gpu: args.gpu } : {}),
            ...(Array.isArray(args.require_tags)
              ? { require_tags: args.require_tags.filter((x): x is string => typeof x === "string") }
              : {}),
            ...(typeof args.node === "string" ? { node: args.node } : {}),
            ...(typeof args.min_memory_mb === "number" ? { min_memory_mb: args.min_memory_mb } : {}),
            ...(args.fallback === "container" || args.fallback === "none" ? { fallback: args.fallback } : {}),
            ...(typeof args.image === "string" ? { image: args.image } : {}),
            ...(args.env && typeof args.env === "object" && !Array.isArray(args.env)
              ? { env: args.env as Record<string, string> }
              : {}),
            ...(typeof args.cwd === "string" ? { cwd: args.cwd } : {}),
            ...(args.files && typeof args.files === "object" && !Array.isArray(args.files)
              ? { files: args.files as Record<string, string> }
              : {}),
            ...(args.git && typeof args.git === "object" && !Array.isArray(args.git)
              ? { git: args.git as { url: string; ref?: string } }
              : {}),
            ...(resolvedInputUploadId ? { input_upload_id: resolvedInputUploadId } : {}),
            ...(Array.isArray(args.artifact_dirs)
              ? { artifact_dirs: args.artifact_dirs.filter((x): x is string => typeof x === "string") }
              : {}),
            ...(typeof args.delete_after_job === "boolean" ? { delete_after_job: args.delete_after_job } : {}),
            wait_ms: waitMs,
          };

          const submitRes = await hub.fetch("http://jobs/internal/jobs/submit", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(submitInput),
          });
          const job = (await submitRes.json()) as JobRecord & { error?: string };
          if (!submitRes.ok) {
            return rpcResult(id, toolError(typeof job.error === "string" ? job.error : "job submission failed"));
          }

          // SEP-2663: If still working AND client declared `io.modelcontextprotocol/tasks`,
          // return `CreateTaskResult` (`resultType: "task"`)!
          if (job.status === "working" && clientCaps.tasks) {
            return rpcResult(id, {
              resultType: "task",
              ...jobToTaskFields(job),
            });
          }

          return rpcResult(id, await formatJobToolResult(env, origin, job, clientCaps.filesDownload));
        }

        case "get_job": {
          const jobId = typeof args.job_id === "string" ? args.job_id : "";
          if (!jobId) return rpcError(id, -32602, "missing required parameter: job_id");
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(jobId)}`);
          if (res.status === 404) return rpcResult(id, toolError(`job not found: ${jobId}`));
          const job = (await res.json()) as JobRecord;
          return rpcResult(id, await formatJobToolResult(env, origin, job, clientCaps.filesDownload));
        }

        case "get_job_logs": {
          const jobId = typeof args.job_id === "string" ? args.job_id : "";
          if (!jobId) return rpcError(id, -32602, "missing required parameter: job_id");
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const offset = typeof args.offset === "number" ? args.offset : 0;
          const limit = typeof args.limit === "number" ? args.limit : 65536;
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch(
            `http://jobs/internal/jobs/${encodeURIComponent(jobId)}/logs?offset=${offset}&limit=${limit}`,
          );
          const data = await res.json();
          if (!res.ok) return rpcResult(id, toolError(JSON.stringify(data)));
          return rpcResult(id, toolJson(data));
        }

        case "get_artifact": {
          const jobId = typeof args.job_id === "string" ? args.job_id : "";
          const relPath = typeof args.path === "string" ? args.path : "";
          if (!jobId || !relPath) {
            return rpcError(id, -32602, "missing required parameters: job_id and path");
          }
          if (!env.JOB_HUB || !env.ARTIFACTS) {
            return rpcError(id, -32603, "JOB_HUB or ARTIFACTS binding unavailable");
          }
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(jobId)}`);
          if (res.status === 404) return rpcResult(id, toolError(`job not found: ${jobId}`));
          const job = (await res.json()) as JobRecord;
          const art = job.artifacts.find((a) => a.path === relPath || a.name === relPath);
          if (!art) return rpcResult(id, toolError(`artifact "${relPath}" not found on job ${jobId}`));

          const inlineMax = typeof args.inline_max_bytes === "number" ? args.inline_max_bytes : 65536;
          const { artifacts, mcpDownloads } = await hydrateJobArtifacts(env, origin, [art]);
          const hydrated = artifacts[0]!;
          const isText =
            art.mime_type.startsWith("text/") ||
            art.mime_type === "application/json" ||
            art.mime_type === "image/svg+xml";

          let inlineText: string | undefined;
          if (isText && art.size <= inlineMax) {
            const obj = await env.ARTIFACTS.get(art.r2_key);
            if (obj) inlineText = await obj.text();
          }

          const meta =
            clientCaps.filesDownload && mcpDownloads.length > 0
              ? { [EXT_FILES]: { downloads: mcpDownloads } }
              : undefined;
          return rpcResult(
            id,
            toolJson(
              {
                ...hydrated,
                ...(inlineText !== undefined ? { content: inlineText } : {}),
              },
              meta ? { meta } : undefined,
            ),
          );
        }

        case "cancel_job": {
          const jobId = typeof args.job_id === "string" ? args.job_id : "";
          if (!jobId) return rpcError(id, -32602, "missing required parameter: job_id");
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch(`http://jobs/internal/jobs/${encodeURIComponent(jobId)}/cancel`, {
            method: "POST",
          });
          if (res.status === 404) return rpcResult(id, toolError(`job not found: ${jobId}`));
          return rpcResult(id, toolJson({ ok: true, job_id: jobId, cancelled: true }));
        }

        case "list_jobs": {
          if (!env.JOB_HUB) return rpcError(id, -32603, "JOB_HUB binding unavailable");
          const limit = typeof args.limit === "number" ? args.limit : 25;
          const hub = env.JOB_HUB.getByName("global");
          const res = await hub.fetch(`http://jobs/internal/jobs?limit=${limit}`);
          const data = await res.json();
          return rpcResult(id, toolJson(data));
        }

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

        case "cluster_status": {
          const [config, stats, nodesRes, jobsRes, cacheRes] = await Promise.all([
            getClusterConfig(env.KEYSTONE),
            getBuildStats(env.KEYSTONE),
            env.MESH_HUB
              ? env.MESH_HUB.getByName("global")
                  .fetch("http://mesh/mesh/nodes")
                  .then((r) => (r.ok ? r.json() : { nodes: [] }))
                  .catch(() => ({ nodes: [] }))
              : Promise.resolve({ nodes: [] }),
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
          const nodes = ((nodesRes as { nodes?: unknown[] }).nodes ?? []) as Array<{
            online?: boolean;
            capabilities?: { cpu_cores?: number };
            telemetry?: { load_avg_1m?: number; active_jobs?: number } | null;
          }>;
          const onlineNodes = nodes.filter((n) => n.online);
          const totalCores = onlineNodes.reduce(
            (sum, n) => sum + Math.max(0, n.capabilities?.cpu_cores ?? 0),
            0,
          );
          const totalLoad = onlineNodes.reduce(
            (sum, n) => sum + Math.max(0, n.telemetry?.load_avg_1m ?? 0),
            0,
          );
          const jobs = ((jobsRes as { jobs?: Array<{ status?: string }> }).jobs ?? []);
          const runningJobs = jobs.filter((j) => j.status === "working").length;
          return rpcResult(
            id,
            toolJson({
              ok: true,
              fleet: {
                total_nodes: nodes.length,
                online_nodes: onlineNodes.length,
                total_cores: totalCores,
                cluster_load_ratio:
                  totalCores > 0 ? Math.round((totalLoad / totalCores) * 1000) / 1000 : 0,
              },
              jobs: {
                running: runningJobs,
                recent_total: jobs.length,
              },
              config,
              builds: stats,
              cache: cacheRes,
            }),
          );
        }

        case "config_get": {
          const config = await getClusterConfig(env.KEYSTONE);
          return rpcResult(id, toolJson({ config }));
        }

        case "config_set": {
          const patch: ClusterConfigPatch = {};
          if (typeof args.clusterOverflowRatio === "number") {
            patch.clusterOverflowRatio = args.clusterOverflowRatio;
          }
          if (typeof args.nodeOverloadRatio === "number") {
            patch.nodeOverloadRatio = args.nodeOverloadRatio;
          }
          if (typeof args.warmMaxLoadRatio === "number") {
            patch.warmMaxLoadRatio = args.warmMaxLoadRatio;
          }
          if (typeof args.allowCloudOverflow === "boolean") {
            patch.allowCloudOverflow = args.allowCloudOverflow;
          }
          if (args.maxCloudContainers === null || typeof args.maxCloudContainers === "number") {
            patch.maxCloudContainers = args.maxCloudContainers;
          }
          if (typeof args.maxJobTimeoutSecs === "number") {
            patch.maxJobTimeoutSecs = args.maxJobTimeoutSecs;
          }
          if (args.defaultCloudImage === "rust-stable" || args.defaultCloudImage === "bun-vite") {
            patch.defaultCloudImage = args.defaultCloudImage;
          }
          const config = await setClusterConfig(env.KEYSTONE, patch);
          return rpcResult(id, toolJson({ ok: true, config }));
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
