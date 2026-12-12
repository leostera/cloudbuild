import { DurableObject } from "cloudflare:workers";

import type { WorkerEnv } from "./build-box.ts";
import {
  HEARTBEAT_STALE_MS,
  NODE_ID_RE,
  parseConstraintsFromHeaders,
  parseConstraintsFromObject,
  routeBuild,
  type LiveNodeView,
  type NodeCapabilities,
  type NodeTelemetry,
} from "./mesh-router.ts";
import { listMeshNodes, recordBuildSession, recordMeshNode } from "./metadata.ts";

const HEARTBEAT_INTERVAL_MS = 5_000;
const KEYSTONE_SYNC_MIN_MS = 30_000;
const SESSION_HANDSHAKE_TIMEOUT_MS = 15_000;
const MAX_BUFFERED_CLIENT_FRAMES = 64;
const WORKSPACE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

interface ConnectedAgent {
  nodeId: string;
  ws: WebSocket;
  capabilities: NodeCapabilities;
  telemetry: NodeTelemetry;
  connectedAt: string;
  lastSeenAt: string;
  lastHeartbeatMs: number;
  lastKeystoneSyncMs: number;
  inFlightSessions: number;
  totalJobs: number;
}

interface PendingSession {
  sessionId: string;
  nodeId: string;
  workspaceId: string;
  clientWs: WebSocket;
  earlyFrames: Array<string | ArrayBuffer>;
  timer: ReturnType<typeof setTimeout>;
  closed: boolean;
  releaseSlot: () => void;
}

type AgentWireMessage =
  | { type: "register"; capabilities: NodeCapabilities; telemetry: NodeTelemetry }
  | { type: "heartbeat"; telemetry: NodeTelemetry }
  | { type: "pong"; ts?: number };

export interface NodeSummaryJson {
  node_id: string;
  online: boolean;
  capabilities: NodeCapabilities;
  telemetry: NodeTelemetry | null;
  connected_at: string | null;
  last_seen_at: string;
  total_jobs: number;
}

export interface CloudContainerSummaryJson {
  workspace_id: string;
  instance_id: string;
  status: "running" | "warm";
  active_sessions: number;
  total_jobs: number;
  started_at: string;
  last_seen_at: string;
}

interface TrackedContainer {
  workspaceId: string;
  instanceId: string;
  activeSessions: number;
  totalJobs: number;
  startedAt: string;
  lastSeenAt: string;
  lastActivityMs: number;
}

const CONTAINER_WARM_TTL_MS = 10 * 60 * 1000;

function safeClose(ws: WebSocket, code = 1000, reason = ""): void {
  const validCode = code === 1000 || (code >= 3000 && code <= 4999) ? code : 1000;
  try {
    ws.close(validCode, reason.slice(0, 120));
  } catch {
    // ignore already-closed sockets
  }
}

function parseWorkspaceId(raw: string | null): string {
  if (raw && WORKSPACE_ID_RE.test(raw)) {
    return raw;
  }
  return "default";
}

/**
 * Global Mesh Hub Durable Object (`MESH_HUB`).
 *
 * Manages outbound WebSocket connections from self-hosted build agents (`mac-01`,
 * Linux GPU boxes, etc.), evaluates capability & load-based routing constraints on
 * incoming `/ws` build requests, tunnels client ↔ agent sessions 1:1, and falls back
 * to Cloudflare Containers (`BUILD_BOX`) for generic Linux builds when no agent matches.
 */
export class MeshHub extends DurableObject<WorkerEnv> {
  private readonly agents = new Map<string, ConnectedAgent>();
  private readonly pendingSessions = new Map<string, PendingSession>();
  private readonly containers = new Map<string, TrackedContainer>();
  private historicalNodes: NodeSummaryJson[] | null = null;
  private historicalFetchedAtMs = 0;
  private historicalRefreshInFlight = false;

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/mesh/agent") {
      return this.handleAgentConnect(request);
    }

    if (url.pathname.startsWith("/mesh/session/")) {
      const sessionId = url.pathname.slice("/mesh/session/".length);
      return this.handleAgentSessionConnect(request, sessionId);
    }

    if (url.pathname === "/mesh/nodes" && request.method === "GET") {
      const nodes = await this.mergedNodeSummaries();
      const containers = this.activeContainerSummaries();
      return Response.json({ nodes, containers });
    }

    if (url.pathname === "/mesh/container-release" && request.method === "POST") {
      const body = (await request.json().catch(() => ({}))) as { workspace_id?: string };
      if (body.workspace_id) {
        const entry = this.containers.get(body.workspace_id);
        if (entry) {
          entry.activeSessions = Math.max(0, entry.activeSessions - 1);
          entry.lastActivityMs = Date.now();
          entry.lastSeenAt = new Date(entry.lastActivityMs).toISOString();
        }
      }
      return Response.json({ ok: true });
    }

    if (url.pathname === "/mesh/route-preview" && request.method === "POST") {
      return this.handleRoutePreview(request);
    }

    if (url.pathname === "/ws") {
      return this.handleClientWs(request);
    }

    return new Response("not found", { status: 404 });
  }

  private activeContainerSummaries(nowMs = Date.now()): CloudContainerSummaryJson[] {
    const out: CloudContainerSummaryJson[] = [];
    for (const [wsId, c] of this.containers.entries()) {
      if (c.activeSessions === 0 && nowMs - c.lastActivityMs > CONTAINER_WARM_TTL_MS) {
        this.containers.delete(wsId);
        continue;
      }
      out.push({
        workspace_id: c.workspaceId,
        instance_id: c.instanceId,
        status: c.activeSessions > 0 ? "running" : "warm",
        active_sessions: c.activeSessions,
        total_jobs: c.totalJobs,
        started_at: c.startedAt,
        last_seen_at: c.lastSeenAt,
      });
    }
    out.sort((a, b) => {
      if (a.status !== b.status) return a.status === "running" ? -1 : 1;
      return b.last_seen_at.localeCompare(a.last_seen_at);
    });
    return out;
  }

  private liveNodes(nowMs = Date.now()): LiveNodeView[] {
    const out: LiveNodeView[] = [];
    for (const agent of this.agents.values()) {
      const online = nowMs - agent.lastHeartbeatMs <= HEARTBEAT_STALE_MS;
      // Use max(heartbeat active_jobs, hub inFlightSessions) — proved by spec/mesh_router.spock
      // to prevent oversubscribing a node between 5s heartbeats.
      const effectiveActiveJobs = Math.max(agent.telemetry.active_jobs, agent.inFlightSessions);
      out.push({
        node_id: agent.nodeId,
        online,
        capabilities: agent.capabilities,
        telemetry: {
          ...agent.telemetry,
          active_jobs: effectiveActiveJobs,
        },
        connected_at: agent.connectedAt,
        last_seen_at: agent.lastSeenAt,
        last_heartbeat_ms: agent.lastHeartbeatMs,
        total_jobs: agent.totalJobs,
      });
    }
    return out;
  }

  private refreshHistoricalInBackground(): void {
    if (this.historicalRefreshInFlight || !this.env.KEYSTONE) return;
    this.historicalRefreshInFlight = true;
    this.ctx.waitUntil(
      listMeshNodes(this.env.KEYSTONE, 100)
        .then((stored) => {
          this.historicalNodes = stored.map((rec) => ({
            node_id: rec.nodeId,
            online: false,
            capabilities: rec.capabilities,
            telemetry: rec.telemetry,
            connected_at: null,
            last_seen_at: rec.lastSeenAt,
            total_jobs: rec.totalJobs,
          }));
          this.historicalFetchedAtMs = Date.now();
        })
        .catch(() => {})
        .finally(() => {
          this.historicalRefreshInFlight = false;
        }),
    );
  }

  private async mergedNodeSummaries(): Promise<NodeSummaryJson[]> {
    const nowMs = Date.now();
    const byId = new Map<string, NodeSummaryJson>();

    // 1. Historical nodes from KeystoneDB — served from in-memory cache so GET /mesh/nodes
    // stays sub-100ms instead of blocking on a Keystone RPC every request.
    if (this.historicalNodes === null && this.env.KEYSTONE) {
      // Cold DO start: kick off background warm AND return live agents immediately if any are connected;
      // only block briefly on first call if no live agents exist yet.
      if (this.agents.size === 0) {
        const stored = await listMeshNodes(this.env.KEYSTONE, 100).catch(() => []);
        this.historicalNodes = stored.map((rec) => ({
          node_id: rec.nodeId,
          online: false,
          capabilities: rec.capabilities,
          telemetry: rec.telemetry,
          connected_at: null,
          last_seen_at: rec.lastSeenAt,
          total_jobs: rec.totalJobs,
        }));
        this.historicalFetchedAtMs = nowMs;
      } else {
        this.refreshHistoricalInBackground();
      }
    } else if (nowMs - this.historicalFetchedAtMs >= KEYSTONE_SYNC_MIN_MS) {
      this.refreshHistoricalInBackground();
    }

    for (const rec of this.historicalNodes ?? []) {
      byId.set(rec.node_id, rec);
    }

    // 2. Live connected agents override with real-time telemetry.
    for (const agent of this.agents.values()) {
      const online = nowMs - agent.lastHeartbeatMs <= HEARTBEAT_STALE_MS;
      const prev = byId.get(agent.nodeId);
      byId.set(agent.nodeId, {
        node_id: agent.nodeId,
        online,
        capabilities: agent.capabilities,
        telemetry: {
          ...agent.telemetry,
          active_jobs: Math.max(agent.telemetry.active_jobs, agent.inFlightSessions),
        },
        connected_at: online ? agent.connectedAt : null,
        last_seen_at: agent.lastSeenAt,
        total_jobs: Math.max(agent.totalJobs, prev?.total_jobs ?? 0),
      });
    }

    return [...byId.values()].sort((a, b) => {
      if (a.online !== b.online) return a.online ? -1 : 1;
      return a.node_id.localeCompare(b.node_id);
    });
  }

  private handleAgentConnect(request: Request): Response {
    const upgrade = request.headers.get("Upgrade");
    if (!upgrade || upgrade.toLowerCase() !== "websocket") {
      return new Response("expected Upgrade: websocket", { status: 426 });
    }

    const pair = new WebSocketPair();
    const clientSide = pair[0];
    const serverSide = pair[1];
    serverSide.accept();

    let registeredNodeId: string | null = null;

    serverSide.addEventListener("message", (event) => {
      if (typeof event.data !== "string") {
        return;
      }
      let msg: AgentWireMessage;
      try {
        msg = JSON.parse(event.data) as AgentWireMessage;
      } catch {
        serverSide.send(JSON.stringify({ type: "error", message: "invalid json" }));
        return;
      }

      if (msg.type === "register") {
        const cap = msg.capabilities;
        const tel = msg.telemetry;
        if (!cap || typeof cap.node_id !== "string" || !NODE_ID_RE.test(cap.node_id)) {
          serverSide.send(
            JSON.stringify({ type: "error", message: "invalid node_id in register message" }),
          );
          safeClose(serverSide, 1008, "invalid node_id");
          return;
        }

        const nowMs = Date.now();
        const nowIso = new Date(nowMs).toISOString();
        const prev = this.agents.get(cap.node_id);
        if (prev && prev.ws !== serverSide) {
          safeClose(prev.ws, 1012, "replaced by newer connection");
        }

        const entry: ConnectedAgent = {
          nodeId: cap.node_id,
          ws: serverSide,
          capabilities: cap,
          telemetry: tel,
          connectedAt: nowIso,
          lastSeenAt: nowIso,
          lastHeartbeatMs: nowMs,
          lastKeystoneSyncMs: nowMs,
          inFlightSessions: prev && prev.ws === serverSide ? prev.inFlightSessions : 0,
          totalJobs: prev?.totalJobs ?? 0,
        };
        this.agents.set(cap.node_id, entry);
        registeredNodeId = cap.node_id;

        serverSide.send(
          JSON.stringify({
            type: "registered",
            node_id: cap.node_id,
            heartbeat_interval_ms: HEARTBEAT_INTERVAL_MS,
          }),
        );

        this.ctx.waitUntil(
          recordMeshNode(this.env.KEYSTONE, {
            nodeId: cap.node_id,
            online: true,
            capabilities: cap,
            telemetry: tel,
            connectedAt: nowIso,
            lastSeenAt: nowIso,
          })
            .then((rec) => {
              if (rec) {
                entry.totalJobs = Math.max(entry.totalJobs, rec.totalJobs);
              }
            })
            .catch((err) => console.warn("keystone mesh register failed", err)),
        );
        return;
      }

      if (msg.type === "heartbeat" && registeredNodeId) {
        const agent = this.agents.get(registeredNodeId);
        if (!agent || agent.ws !== serverSide) return;
        const nowMs = Date.now();
        const nowIso = new Date(nowMs).toISOString();
        agent.telemetry = msg.telemetry;
        agent.lastHeartbeatMs = nowMs;
        agent.lastSeenAt = nowIso;

        if (nowMs - agent.lastKeystoneSyncMs >= KEYSTONE_SYNC_MIN_MS) {
          agent.lastKeystoneSyncMs = nowMs;
          this.ctx.waitUntil(
            recordMeshNode(this.env.KEYSTONE, {
              nodeId: agent.nodeId,
              online: true,
              capabilities: agent.capabilities,
              telemetry: agent.telemetry,
              connectedAt: agent.connectedAt,
              lastSeenAt: nowIso,
            }).catch((err) => console.warn("keystone mesh heartbeat sync failed", err)),
          );
        }
      }
    });

    const handleDisconnect = () => {
      if (!registeredNodeId) return;
      const agent = this.agents.get(registeredNodeId);
      if (!agent || agent.ws !== serverSide) return;
      this.agents.delete(registeredNodeId);
      // Cancel any pending tunnels waiting for this offline agent (no_orphan_session invariant).
      for (const [sid, pending] of this.pendingSessions.entries()) {
        if (pending.nodeId === registeredNodeId) {
          clearTimeout(pending.timer);
          this.pendingSessions.delete(sid);
          pending.closed = true;
          pending.releaseSlot();
          safeClose(pending.clientWs, 1011, `mesh node ${registeredNodeId} disconnected`);
        }
      }
      const nowIso = new Date().toISOString();
      this.ctx.waitUntil(
        recordMeshNode(this.env.KEYSTONE, {
          nodeId: agent.nodeId,
          online: false,
          capabilities: agent.capabilities,
          telemetry: agent.telemetry,
          connectedAt: null,
          lastSeenAt: nowIso,
        }).catch((err) => console.warn("keystone mesh disconnect sync failed", err)),
      );
    };

    serverSide.addEventListener("close", handleDisconnect);
    serverSide.addEventListener("error", handleDisconnect);

    return new Response(null, { status: 101, webSocket: clientSide });
  }

  private async handleClientWs(request: Request): Promise<Response> {
    const upgrade = request.headers.get("Upgrade");
    if (!upgrade || upgrade.toLowerCase() !== "websocket") {
      return new Response("expected Upgrade: websocket", { status: 426 });
    }

    const workspaceId = parseWorkspaceId(request.headers.get("X-Cloudbuild-Workspace"));
    const parsed = parseConstraintsFromHeaders(request.headers);
    if (!parsed.ok) {
      return new Response(parsed.error, { status: 400 });
    }

    const decision = routeBuild(parsed.constraints, workspaceId, this.liveNodes());

    if (decision.kind === "reject") {
      return new Response(decision.reason, {
        status: decision.status,
        headers: { "X-Cloudbuild-Error": decision.reason.slice(0, 512) },
      });
    }

    if (decision.kind === "container") {
      const nowMs = Date.now();
      const nowIso = new Date(nowMs).toISOString();
      const prev = this.containers.get(workspaceId);
      this.containers.set(workspaceId, {
        workspaceId,
        instanceId: `cf:${workspaceId}`,
        activeSessions: (prev?.activeSessions ?? 0) + 1,
        totalJobs: (prev?.totalJobs ?? 0) + 1,
        startedAt: prev?.startedAt ?? nowIso,
        lastSeenAt: nowIso,
        lastActivityMs: nowMs,
      });
      const stub = this.env.BUILD_BOX.getByName(workspaceId);
      return stub.fetch(request);
    }

    const agent = this.agents.get(decision.node_id);
    if (!agent) {
      const msg = `selected mesh node "${decision.node_id}" disconnected`;
      return new Response(msg, { status: 503, headers: { "X-Cloudbuild-Error": msg } });
    }

    // Reserve a hub-side concurrency slot immediately (released idempotently on timeout/close).
    agent.inFlightSessions += 1;
    let slotReleased = false;
    const releaseSlot = () => {
      if (slotReleased) return;
      slotReleased = true;
      agent.inFlightSessions = Math.max(0, agent.inFlightSessions - 1);
    };

    const sessionId = crypto.randomUUID();
    const pair = new WebSocketPair();
    const clientRespWs = pair[0];
    const hubClientWs = pair[1];
    hubClientWs.accept();

    const pending: PendingSession = {
      sessionId,
      nodeId: agent.nodeId,
      workspaceId,
      clientWs: hubClientWs,
      earlyFrames: [],
      closed: false,
      releaseSlot,
      timer: setTimeout(() => {
        const entry = this.pendingSessions.get(sessionId);
        if (!entry) return;
        this.pendingSessions.delete(sessionId);
        entry.closed = true;
        entry.releaseSlot();
        safeClose(entry.clientWs, 1011, `mesh node ${agent.nodeId} timed out opening session`);
      }, SESSION_HANDSHAKE_TIMEOUT_MS),
    };

    const onEarlyMessage = (ev: MessageEvent) => {
      if (this.pendingSessions.has(sessionId)) {
        if (pending.earlyFrames.length < MAX_BUFFERED_CLIENT_FRAMES) {
          pending.earlyFrames.push(ev.data as string | ArrayBuffer);
        }
      }
    };
    const onEarlyClose = () => {
      const entry = this.pendingSessions.get(sessionId);
      if (!entry) return;
      clearTimeout(entry.timer);
      this.pendingSessions.delete(sessionId);
      entry.closed = true;
      entry.releaseSlot();
    };

    hubClientWs.addEventListener("message", onEarlyMessage);
    hubClientWs.addEventListener("close", onEarlyClose);
    hubClientWs.addEventListener("error", onEarlyClose);

    this.pendingSessions.set(sessionId, pending);

    try {
      agent.ws.send(
        JSON.stringify({
          type: "accept_session",
          session_id: sessionId,
          workspace_id: workspaceId,
        }),
      );
    } catch {
      clearTimeout(pending.timer);
      this.pendingSessions.delete(sessionId);
      releaseSlot();
      safeClose(hubClientWs, 1011, "failed to signal mesh agent");
      const msg = `mesh node "${agent.nodeId}" control channel broken`;
      return new Response(msg, { status: 503, headers: { "X-Cloudbuild-Error": msg } });
    }

    agent.totalJobs += 1;
    const startedAt = new Date().toISOString();
    this.ctx.waitUntil(
      Promise.all([
        recordBuildSession(this.env.KEYSTONE, {
          sessionId,
          workspaceId,
          imageName: `mesh:${agent.capabilities.os}/${agent.capabilities.arch}`,
          instance: agent.nodeId,
          startedAt,
          coldStart: false,
          restoredSnapshot: false,
          routedTo: `node:${agent.nodeId}`,
        }),
        recordMeshNode(this.env.KEYSTONE, {
          nodeId: agent.nodeId,
          online: true,
          capabilities: agent.capabilities,
          telemetry: agent.telemetry,
          connectedAt: agent.connectedAt,
          lastSeenAt: startedAt,
          incrementJobs: true,
        }),
      ]).catch((err) => console.warn("keystone mesh session record failed", err)),
    );

    return new Response(null, {
      status: 101,
      webSocket: clientRespWs,
      headers: {
        "X-Cloudbuild-Routed-To": `node:${agent.nodeId}`,
      },
    });
  }

  private handleAgentSessionConnect(request: Request, sessionId: string): Response {
    const upgrade = request.headers.get("Upgrade");
    if (!upgrade || upgrade.toLowerCase() !== "websocket") {
      return new Response("expected Upgrade: websocket", { status: 426 });
    }

    const pending = this.pendingSessions.get(sessionId);
    if (!pending || pending.closed) {
      return new Response("unknown or expired mesh session", { status: 404 });
    }
    clearTimeout(pending.timer);
    this.pendingSessions.delete(sessionId);

    const pair = new WebSocketPair();
    const agentRespWs = pair[0];
    const hubAgentWs = pair[1];
    hubAgentWs.accept();

    const hubClientWs = pending.clientWs;

    // Flush any frames the client sent while waiting for the agent tunnel to attach.
    for (const frame of pending.earlyFrames) {
      try {
        hubAgentWs.send(frame);
      } catch {
        pending.releaseSlot();
        safeClose(hubClientWs, 1011, "agent session closed during flush");
        safeClose(hubAgentWs, 1011, "flush error");
        return new Response(null, { status: 101, webSocket: agentRespWs });
      }
    }
    pending.earlyFrames.length = 0;

    // Pipe bidirectional text & binary frames 1:1.
    hubClientWs.addEventListener("message", (ev) => {
      try {
        hubAgentWs.send(ev.data as string | ArrayBuffer);
      } catch {
        pending.releaseSlot();
        safeClose(hubClientWs, 1011, "agent tunnel broken");
      }
    });
    hubAgentWs.addEventListener("message", (ev) => {
      try {
        hubClientWs.send(ev.data as string | ArrayBuffer);
      } catch {
        pending.releaseSlot();
        safeClose(hubAgentWs, 1011, "client tunnel broken");
      }
    });

    hubClientWs.addEventListener("close", (ev) => {
      pending.releaseSlot();
      safeClose(hubAgentWs, ev.code === 1005 ? 1000 : ev.code, ev.reason);
    });
    hubAgentWs.addEventListener("close", (ev) => {
      pending.releaseSlot();
      safeClose(hubClientWs, ev.code === 1005 ? 1000 : ev.code, ev.reason);
    });
    hubClientWs.addEventListener("error", () => {
      pending.releaseSlot();
      safeClose(hubAgentWs, 1011, "client error");
    });
    hubAgentWs.addEventListener("error", () => {
      pending.releaseSlot();
      safeClose(hubClientWs, 1011, "agent error");
    });

    return new Response(null, { status: 101, webSocket: agentRespWs });
  }

  private async handleRoutePreview(request: Request): Promise<Response> {
    let body: Record<string, unknown>;
    try {
      body = (await request.json()) as Record<string, unknown>;
    } catch {
      return Response.json({ error: "invalid JSON body" }, { status: 400 });
    }
    const workspaceId =
      typeof body.workspace_id === "string" && WORKSPACE_ID_RE.test(body.workspace_id)
        ? body.workspace_id
        : "default";
    const parsed = parseConstraintsFromObject(body);
    if (!parsed.ok) {
      return Response.json({ error: parsed.error }, { status: 400 });
    }
    const live = this.liveNodes();
    const decision = routeBuild(parsed.constraints, workspaceId, live);
    return Response.json({
      workspace_id: workspaceId,
      constraints: parsed.constraints,
      online_nodes: live.filter((n) => n.online).length,
      decision,
    });
  }
}
