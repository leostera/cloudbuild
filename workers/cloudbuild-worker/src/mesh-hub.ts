import { DurableObject } from "cloudflare:workers";

import type { WorkerEnv } from "./build-box.ts";
import {
  DEFAULT_PROBE_TTL_SECS,
  HEARTBEAT_STALE_MS,
  NEGATIVE_PROBE_TTL_SECS,
  NODE_ID_RE,
  nodeHasShellPrereq,
  parseConstraintsFromHeaders,
  parseConstraintsFromObject,
  parseProbesList,
  probeCacheKey,
  probeRequiredShellTag,
  routeBuild,
  type ArchKind,
  type CapabilityProbe,
  type LiveNodeView,
  type NodeCapabilities,
  type NodeTelemetry,
  type OsKind,
  type ProbeOutcome,
  type RoutingPolicy,
} from "./mesh-router.ts";
import {
  DEFAULT_CLUSTER_CONFIG,
  getClusterConfig,
  listMeshNodes,
  recordBuildSession,
  recordMeshNode,
  type ClusterConfig,
} from "./metadata.ts";

const HEARTBEAT_INTERVAL_MS = 5_000;
const KEYSTONE_SYNC_MIN_MS = 30_000;
const SESSION_HANDSHAKE_TIMEOUT_MS = 15_000;
const MAX_BUFFERED_CLIENT_FRAMES = 64;
const WORKSPACE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

interface CachedProbeEntry {
  probeName: string;
  outcome: ProbeOutcome;
  expiresAtMs: number;
}

interface PendingProbe {
  nodeId: string;
  agentWs: WebSocket;
  resolve: (results: ProbeOutcome[]) => void;
  timer: ReturnType<typeof setTimeout>;
}

interface ConnectedAgent {
  nodeId: string;
  ws: WebSocket;
  capabilities: NodeCapabilities;
  telemetry: NodeTelemetry;
  probedCache: Map<string, CachedProbeEntry>;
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
  agentWs: WebSocket;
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
  | { type: "probe_result"; probe_id: string; results: ProbeOutcome[] }
  | { type: "pong"; ts?: number };

export interface ProbeNodeReport {
  node_id: string;
  cached: boolean;
  results: ProbeOutcome[];
}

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
  private readonly pendingProbes = new Map<string, PendingProbe>();
  private readonly nodeInFlight = new Map<string, number>();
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

    if (url.pathname === "/mesh/probe" && request.method === "POST") {
      return this.handleProbeRequest(request);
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

  private effectiveCapabilities(agent: ConnectedAgent, nowMs = Date.now()): NodeCapabilities {
    if (agent.probedCache.size === 0) {
      return agent.capabilities;
    }
    const mergedTags = new Set<string>(agent.capabilities.tags);
    const mergedProps: Record<string, string> = { ...(agent.capabilities.properties ?? {}) };
    for (const [key, entry] of agent.probedCache.entries()) {
      if (entry.expiresAtMs <= nowMs) {
        agent.probedCache.delete(key);
        continue;
      }
      if (entry.outcome.matched) {
        mergedTags.add(entry.outcome.name);
        const val = entry.outcome.version ?? entry.outcome.value;
        if (val) {
          mergedProps[entry.outcome.name] = val;
        }
      }
    }
    return {
      ...agent.capabilities,
      tags: [...mergedTags].sort(),
      properties: Object.keys(mergedProps).length > 0 ? mergedProps : undefined,
    };
  }

  private liveNodes(nowMs = Date.now()): LiveNodeView[] {
    const out: LiveNodeView[] = [];
    for (const agent of this.agents.values()) {
      const online = nowMs - agent.lastHeartbeatMs <= HEARTBEAT_STALE_MS;
      // Use max(heartbeat active_jobs, hub inFlightSessions) — proved by spec/mesh_router.spock
      // to prevent oversubscribing a node between 5s heartbeats.
      const effectiveActiveJobs = Math.max(agent.telemetry.active_jobs, this.getNodeInFlight(agent.nodeId));
      out.push({
        node_id: agent.nodeId,
        online,
        capabilities: this.effectiveCapabilities(agent, nowMs),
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

    // 2. Live connected agents override with real-time telemetry and cached dynamic probes.
    for (const agent of this.agents.values()) {
      const online = nowMs - agent.lastHeartbeatMs <= HEARTBEAT_STALE_MS;
      const prev = byId.get(agent.nodeId);
      byId.set(agent.nodeId, {
        node_id: agent.nodeId,
        online,
        capabilities: this.effectiveCapabilities(agent, nowMs),
        telemetry: {
          ...agent.telemetry,
          active_jobs: Math.max(agent.telemetry.active_jobs, this.getNodeInFlight(agent.nodeId)),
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

  private getNodeInFlight(nodeId: string): number {
    return this.nodeInFlight.get(nodeId) ?? 0;
  }

  private incNodeInFlight(nodeId: string): void {
    const next = this.getNodeInFlight(nodeId) + 1;
    this.nodeInFlight.set(nodeId, next);
    const agent = this.agents.get(nodeId);
    if (agent) agent.inFlightSessions = next;
  }

  private decNodeInFlight(nodeId: string): void {
    const next = Math.max(0, this.getNodeInFlight(nodeId) - 1);
    if (next === 0) {
      this.nodeInFlight.delete(nodeId);
    } else {
      this.nodeInFlight.set(nodeId, next);
    }
    const agent = this.agents.get(nodeId);
    if (agent) agent.inFlightSessions = next;
  }

  /** Cancel pending probes and unattached handshake sessions bound to a specific control socket. */
  private cancelSocketPendingWork(nodeId: string, ws: WebSocket, reason: string): void {
    for (const [pid, pending] of this.pendingProbes.entries()) {
      if (pending.nodeId === nodeId && pending.agentWs === ws) {
        clearTimeout(pending.timer);
        this.pendingProbes.delete(pid);
        pending.resolve([]);
      }
    }
    for (const [sid, pending] of this.pendingSessions.entries()) {
      if (pending.nodeId === nodeId && pending.agentWs === ws) {
        clearTimeout(pending.timer);
        this.pendingSessions.delete(sid);
        pending.closed = true;
        pending.releaseSlot();
        safeClose(pending.clientWs, 1011, reason);
      }
    }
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

        if (registeredNodeId && registeredNodeId !== cap.node_id) {
          serverSide.send(
            JSON.stringify({
              type: "error",
              message: `cannot re-register connection from ${registeredNodeId} to ${cap.node_id}`,
            }),
          );
          safeClose(serverSide, 1008, "node_id immutable per connection");
          return;
        }

        const nowMs = Date.now();
        const nowIso = new Date(nowMs).toISOString();
        const prev = this.agents.get(cap.node_id);
        if (prev && prev.ws !== serverSide) {
          // Immediately cancel pending probes & handshake sessions bound to the replaced control
          // socket so they never wait until timeout (no_orphan_session), while preserving counts
          // for already-attached active data tunnels.
          this.cancelSocketPendingWork(
            cap.node_id,
            prev.ws,
            `mesh node ${cap.node_id} control channel replaced`,
          );
          safeClose(prev.ws, 1012, "replaced by newer connection");
        }

        const isSameConn = Boolean(prev && prev.ws === serverSide);
        const entry: ConnectedAgent = {
          nodeId: cap.node_id,
          ws: serverSide,
          capabilities: cap,
          telemetry: tel,
          // Preserve cached probes on in-session tag reloads; clear on reconnect/restart so newly installed tools are discovered.
          probedCache: isSameConn && prev ? prev.probedCache : new Map(),
          connectedAt: nowIso,
          lastSeenAt: nowIso,
          lastHeartbeatMs: nowMs,
          lastKeystoneSyncMs: nowMs,
          inFlightSessions: this.getNodeInFlight(cap.node_id),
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

      if (msg.type === "probe_result" && registeredNodeId) {
        const pending = this.pendingProbes.get(msg.probe_id);
        if (!pending || pending.nodeId !== registeredNodeId || pending.agentWs !== serverSide) return;
        clearTimeout(pending.timer);
        this.pendingProbes.delete(msg.probe_id);
        pending.resolve(Array.isArray(msg.results) ? msg.results : []);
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
      // Always clean up any probes/pending handshakes bound to this closing socket, even if
      // another connection has already replaced it in `this.agents`.
      this.cancelSocketPendingWork(
        registeredNodeId,
        serverSide,
        `mesh node ${registeredNodeId} disconnected`,
      );
      const agent = this.agents.get(registeredNodeId);
      if (!agent || agent.ws !== serverSide) return;
      this.agents.delete(registeredNodeId);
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

    let probeReports: ProbeNodeReport[] = [];
    if (parsed.constraints.probes && parsed.constraints.probes.length > 0) {
      const probed = await this.runProbesAcrossFleet(parsed.constraints.probes, {
        nodeIds: parsed.constraints.node ? [parsed.constraints.node] : undefined,
        os: parsed.constraints.os,
        arch: parsed.constraints.arch,
        force: false,
      });
      probeReports = probed.reports;
    }

    const policy = await this.loadRoutingPolicy();
    const decision = routeBuild(parsed.constraints, workspaceId, this.liveNodes(), Date.now(), policy);

    if (decision.kind === "reject") {
      const probeDetail = formatProbeRejectionSummary(probeReports);
      const reason = probeDetail ? `${decision.reason}; ${probeDetail}` : decision.reason;
      return new Response(reason, {
        status: decision.status,
        headers: { "X-Cloudbuild-Error": reason.slice(0, 512) },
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

    // Reserve a hub-side concurrency slot by nodeId (released idempotently on timeout/close,
    // even if the agent's control WebSocket reconnected while the data tunnel stayed alive).
    const nodeId = agent.nodeId;
    const controlWs = agent.ws;
    this.incNodeInFlight(nodeId);
    let slotReleased = false;
    const releaseSlot = () => {
      if (slotReleased) return;
      slotReleased = true;
      this.decNodeInFlight(nodeId);
    };

    const sessionId = crypto.randomUUID();
    const pair = new WebSocketPair();
    const clientRespWs = pair[0];
    const hubClientWs = pair[1];
    hubClientWs.accept();

    const pending: PendingSession = {
      sessionId,
      nodeId,
      agentWs: controlWs,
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
    let probeReports: ProbeNodeReport[] = [];
    if (parsed.constraints.probes && parsed.constraints.probes.length > 0) {
      const probed = await this.runProbesAcrossFleet(parsed.constraints.probes, {
        nodeIds: parsed.constraints.node ? [parsed.constraints.node] : undefined,
        os: parsed.constraints.os,
        arch: parsed.constraints.arch,
        force: body.force === true,
      });
      probeReports = probed.reports;
    }
    const live = this.liveNodes();
    const policy = await this.loadRoutingPolicy();
    const decision = routeBuild(parsed.constraints, workspaceId, live, Date.now(), policy);
    return Response.json({
      workspace_id: workspaceId,
      constraints: parsed.constraints,
      online_nodes: live.filter((n) => n.online).length,
      policy,
      probe_reports: probeReports.length > 0 ? probeReports : undefined,
      decision,
    });
  }

  private async loadRoutingPolicy(): Promise<RoutingPolicy> {
    const cfg: ClusterConfig = await getClusterConfig(this.env.KEYSTONE).catch(
      () => DEFAULT_CLUSTER_CONFIG,
    );
    const now = Date.now();
    let activeCloudContainers = 0;
    for (const c of this.containers.values()) {
      if (now - c.lastActivityMs < 5 * 60_000) {
        activeCloudContainers += Math.max(0, c.activeSessions);
      }
    }
    return {
      overloadLoadRatio: cfg.nodeOverloadRatio,
      clusterOverflowRatio: cfg.clusterOverflowRatio,
      warmMaxLoadRatio: cfg.warmMaxLoadRatio,
      allowCloudOverflow: cfg.allowCloudOverflow,
      maxCloudContainers: cfg.maxCloudContainers,
      activeCloudContainers,
    };
  }

  private async handleProbeRequest(request: Request): Promise<Response> {
    let body: Record<string, unknown>;
    try {
      body = (await request.json()) as Record<string, unknown>;
    } catch {
      return Response.json({ error: "invalid JSON body" }, { status: 400 });
    }
    const parsedProbes = parseProbesList(body.probes);
    if (!parsedProbes.ok) {
      return Response.json({ error: parsedProbes.error }, { status: 400 });
    }
    if (parsedProbes.probes.length === 0) {
      return Response.json({ error: "probes must be non-empty" }, { status: 400 });
    }
    const nodeIds = Array.isArray(body.nodes)
      ? body.nodes.filter((n): n is string => typeof n === "string" && NODE_ID_RE.test(n))
      : undefined;
    const force = body.force === true;
    const result = await this.runProbesAcrossFleet(parsedProbes.probes, {
      nodeIds: nodeIds && nodeIds.length > 0 ? nodeIds : undefined,
      force,
    });
    return Response.json(result);
  }

  /**
   * Lazily fan out declarative capability probes to online agents that lack a fresh cache entry,
   * respecting shell/OS/node prerequisites, and merge matched tags + versions onto each node.
   */
  private async runProbesAcrossFleet(
    probes: readonly CapabilityProbe[],
    opts: {
      nodeIds?: readonly string[] | undefined;
      os?: OsKind | undefined;
      arch?: ArchKind | undefined;
      force?: boolean | undefined;
    } = {},
  ): Promise<{ probed_nodes: number; cached_nodes: number; reports: ProbeNodeReport[] }> {
    const nowMs = Date.now();
    const nodeFilter = opts.nodeIds ? new Set(opts.nodeIds) : null;
    const tasks: Array<Promise<ProbeNodeReport>> = [];
    let probedNodes = 0;
    let cachedNodes = 0;

    for (const agent of this.agents.values()) {
      if (nowMs - agent.lastHeartbeatMs > HEARTBEAT_STALE_MS) continue;
      if (nodeFilter && !nodeFilter.has(agent.nodeId)) continue;
      if (opts.os && agent.capabilities.os !== opts.os) continue;
      if (opts.arch && agent.capabilities.arch !== opts.arch) continue;

      const resultsByKey = new Map<string, ProbeOutcome>();
      const toSend: CapabilityProbe[] = [];

      for (const probe of probes) {
        const key = probeCacheKey(probe);
        if (!opts.force) {
          const cached = agent.probedCache.get(key);
          if (cached && cached.expiresAtMs > nowMs) {
            resultsByKey.set(key, cached.outcome);
            continue;
          }
        }
        if (!nodeHasShellPrereq(agent.capabilities, probe)) {
          const reqShell = probeRequiredShellTag(probe) ?? "shell";
          const skipped: ProbeOutcome = {
            name: probe.name,
            matched: false,
            reason: `skipped: missing prerequisite ${reqShell}`,
            duration_ms: 0,
          };
          const negTtlMs = Math.min(probe.ttl_secs ?? DEFAULT_PROBE_TTL_SECS, NEGATIVE_PROBE_TTL_SECS) * 1000;
          agent.probedCache.set(key, {
            probeName: probe.name,
            outcome: skipped,
            expiresAtMs: nowMs + negTtlMs,
          });
          resultsByKey.set(key, skipped);
          continue;
        }
        toSend.push(probe);
      }

      if (toSend.length === 0) {
        cachedNodes += 1;
        tasks.push(
          Promise.resolve({
            node_id: agent.nodeId,
            cached: true,
            results: probes.map((p) => resultsByKey.get(probeCacheKey(p))!),
          }),
        );
        continue;
      }

      probedNodes += 1;
      const probeId = `probe_${crypto.randomUUID().slice(0, 12)}`;
      const maxTimeoutMs = toSend.reduce(
        (acc, p) => Math.max(acc, p.timeout_ms ?? 4_000),
        4_000,
      );
      const waitTimeoutMs = Math.min(maxTimeoutMs * Math.min(toSend.length, 4) + 1_500, 15_000);

      tasks.push(
        new Promise<ProbeNodeReport>((resolveReport) => {
          const finalize = (received: ProbeOutcome[], timedOut: boolean) => {
            const finishMs = Date.now();
            const byName = new Map<string, ProbeOutcome>();
            for (const r of received) {
              byName.set(r.name, r);
            }
            let discoveredChange = false;
            for (const probe of toSend) {
              const key = probeCacheKey(probe);
              const outcome: ProbeOutcome = byName.get(probe.name) ?? {
                name: probe.name,
                matched: false,
                reason: timedOut ? "probe timed out on node" : "no probe response",
                duration_ms: waitTimeoutMs,
              };
              const ttlSecs = outcome.matched
                ? (probe.ttl_secs ?? DEFAULT_PROBE_TTL_SECS)
                : Math.min(probe.ttl_secs ?? DEFAULT_PROBE_TTL_SECS, NEGATIVE_PROBE_TTL_SECS);
              agent.probedCache.set(key, {
                probeName: probe.name,
                outcome,
                expiresAtMs: finishMs + ttlSecs * 1000,
              });
              resultsByKey.set(key, outcome);
              if (outcome.matched) discoveredChange = true;
            }
            if (discoveredChange) {
              const mergedCap = this.effectiveCapabilities(agent, finishMs);
              this.ctx.waitUntil(
                recordMeshNode(this.env.KEYSTONE, {
                  nodeId: agent.nodeId,
                  online: true,
                  capabilities: mergedCap,
                  telemetry: agent.telemetry,
                  connectedAt: agent.connectedAt,
                  lastSeenAt: agent.lastSeenAt,
                }).catch(() => {}),
              );
            }
            resolveReport({
              node_id: agent.nodeId,
              cached: false,
              results: probes.map((p) => resultsByKey.get(probeCacheKey(p))!),
            });
          };

          const timer = setTimeout(() => {
            if (this.pendingProbes.delete(probeId)) {
              finalize([], true);
            }
          }, waitTimeoutMs);

          this.pendingProbes.set(probeId, {
            nodeId: agent.nodeId,
            agentWs: agent.ws,
            timer,
            resolve: (received) => finalize(received, false),
          });

          try {
            agent.ws.send(
              JSON.stringify({
                type: "probe",
                probe_id: probeId,
                probes: toSend,
              }),
            );
          } catch {
            clearTimeout(timer);
            this.pendingProbes.delete(probeId);
            finalize([], false);
          }
        }),
      );
    }

    const reports = await Promise.all(tasks);
    reports.sort((a, b) => a.node_id.localeCompare(b.node_id));
    return { probed_nodes: probedNodes, cached_nodes: cachedNodes, reports };
  }
}

function formatProbeRejectionSummary(reports: readonly ProbeNodeReport[]): string {
  if (reports.length === 0) return "";
  const parts: string[] = [];
  for (const r of reports.slice(0, 6)) {
    const failed = r.results
      .filter((o) => !o.matched)
      .map((o) => `${o.name}: ${o.reason ?? "not found"}`);
    if (failed.length > 0) {
      parts.push(`${r.node_id} (${failed.join(", ")})`);
    }
  }
  return parts.length > 0 ? `probed: ${parts.join("; ")}` : "";
}
