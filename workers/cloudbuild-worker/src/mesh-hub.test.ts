import { describe, expect, mock, test } from "bun:test";

// Minimal deterministic paired WebSocketPair + Cloudflare Response shim for testing MeshHub in Bun.
type Listener = (ev: any) => void;

class MockSocket {
  peer!: MockSocket;
  accepted = false;
  closed = false;
  closeCode: number | null = null;
  closeReason = "";
  sent: Array<string | ArrayBuffer> = [];
  private listeners = new Map<string, Set<Listener>>();

  accept() {
    this.accepted = true;
  }

  addEventListener(type: string, fn: Listener) {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(fn);
  }

  emit(type: string, ev: any) {
    for (const fn of [...(this.listeners.get(type) ?? [])]) {
      fn(ev);
    }
  }

  send(data: string | ArrayBuffer) {
    if (this.closed || this.peer.closed) {
      throw new Error("socket closed");
    }
    this.sent.push(data);
    this.peer.emit("message", { data });
  }

  close(code = 1000, reason = "") {
    if (this.closed) return;
    this.closed = true;
    this.closeCode = code;
    this.closeReason = reason;
    queueMicrotask(() => {
      this.emit("close", { code, reason });
      if (!this.peer.closed) {
        this.peer.closed = true;
        this.peer.closeCode = code;
        this.peer.closeReason = reason;
        this.peer.emit("close", { code, reason });
      }
    });
  }
}

class MockWebSocketPair {
  0: MockSocket;
  1: MockSocket;
  constructor() {
    const a = new MockSocket();
    const b = new MockSocket();
    a.peer = b;
    b.peer = a;
    this[0] = a;
    this[1] = b;
  }
}

// Cloudflare Workers allows `new Response(null, { status: 101, webSocket })`.
const OrigResponse = globalThis.Response;
class CfResponse extends OrigResponse {
  webSocket?: MockSocket;
  private _cfStatus?: number;
  constructor(body?: BodyInit | null, init?: ResponseInit & { webSocket?: MockSocket }) {
    if (init?.status === 101) {
      super(null, { status: 200, headers: init.headers });
      this._cfStatus = 101;
      this.webSocket = init.webSocket;
    } else {
      super(body, init);
    }
  }
  override get status(): number {
    return this._cfStatus ?? super.status;
  }
}

(globalThis as any).WebSocketPair = MockWebSocketPair;
(globalThis as any).Response = CfResponse;

mock.module("cloudflare:workers", () => ({
  DurableObject: class DurableObject<E = unknown> {
    ctx: unknown;
    env: E;
    constructor(ctx: unknown, env: E) {
      this.ctx = ctx;
      this.env = env;
    }
  },
}));

const { MeshHub } = await import("./mesh-hub.ts");

function makeHub() {
  const ctx = { waitUntil: (_p: Promise<unknown>) => {} };
  const env: any = {};
  return new MeshHub(ctx as any, env);
}

function makeCaps(nodeId: string, maxConcurrency = 1) {
  return {
    node_id: nodeId,
    hostname: nodeId,
    os: "macos" as const,
    arch: "aarch64" as const,
    cpu_cores: 8,
    total_memory_mb: 16384,
    gpus: [],
    toolchains: ["cargo", "rustc"],
    tags: ["macos", "ios-signing"],
    max_concurrency: maxConcurrency,
    protocol_version: 1,
  };
}

function makeTelemetry(activeJobs = 0) {
  return {
    load_avg_1m: 0.5,
    free_memory_mb: 12000,
    disk_free_gb: 100,
    active_jobs: activeJobs,
    warm_workspaces: [],
    uptime_secs: 60,
  };
}

async function connectAgent(hub: InstanceType<typeof MeshHub>, nodeId: string, maxConc = 1, activeJobs = 0) {
  const resp = (await hub.fetch(
    new Request("http://hub/mesh/agent", { headers: { Upgrade: "websocket" } }),
  )) as CfResponse;
  expect(resp.status).toBe(101);
  const ws = resp.webSocket!;
  ws.accept();
  const inbox: any[] = [];
  ws.addEventListener("message", (ev) => {
    if (typeof ev.data === "string") inbox.push(JSON.parse(ev.data));
  });
  ws.send(
    JSON.stringify({
      type: "register",
      capabilities: makeCaps(nodeId, maxConc),
      telemetry: makeTelemetry(activeJobs),
    }),
  );
  return { ws, inbox };
}

async function connectClient(hub: InstanceType<typeof MeshHub>, extraHeaders: Record<string, string> = {}) {
  const resp = (await hub.fetch(
    new Request("http://hub/ws", {
      headers: {
        Upgrade: "websocket",
        "X-Cloudbuild-Os": "macos",
        "X-Cloudbuild-Fallback": "none",
        ...extraHeaders,
      },
    }),
  )) as CfResponse;
  return resp;
}

describe("MeshHub reconnect, session orphan, and concurrency slot coherence", () => {
  test("agent reconnect takeover immediately cancels pending sessions on replaced socket (no_orphan_session)", async () => {
    const hub = makeHub();
    const agent1 = await connectAgent(hub, "mac-01", 2);

    // Client connects; hub dispatches accept_session to agent1 (still pending handshake).
    const clientResp = await connectClient(hub);
    expect(clientResp.status).toBe(101);
    const clientWs = clientResp.webSocket!;
    expect(agent1.inbox.some((m) => m.type === "accept_session")).toBe(true);
    expect(clientWs.closed).toBe(false);

    // Agent reconnects on a new control socket BEFORE accepting the pending session.
    const agent2 = await connectAgent(hub, "mac-01", 2);
    await new Promise((r) => setTimeout(r, 5));
    expect(agent1.ws.closed).toBe(true);

    // Replaced socket's pending client session MUST be closed immediately (not orphaned until 20s timeout).
    expect(clientWs.closed).toBe(true);
    agent2.ws.close();
  });

  test("control-plane reconnect preserves active tunnel slot count (no oversubscription) and releases cleanly on tunnel close", async () => {
    const hub = makeHub();
    const agent1 = await connectAgent(hub, "mac-01", 1, 0);

    // 1. Client 1 connects and agent1 attaches its data tunnel -> 1/1 active session.
    const c1Resp = await connectClient(hub);
    expect(c1Resp.status).toBe(101);
    const acceptMsg = agent1.inbox.find((m) => m.type === "accept_session");
    expect(acceptMsg).toBeDefined();

    const tunnelResp = (await hub.fetch(
      new Request(`http://hub/mesh/session/${acceptMsg.session_id}`, {
        headers: { Upgrade: "websocket" },
      }),
    )) as CfResponse;
    expect(tunnelResp.status).toBe(101);
    const agentTunnelWs = tunnelResp.webSocket!;

    // 2. Control socket flaps and reconnects (reporting lagged telemetry active_jobs=0)
    //    while Client 1's data tunnel is STILL running!
    const agent2 = await connectAgent(hub, "mac-01", 1, 0);

    // 3. Client 2 arrives while Client 1's tunnel is still open -> MUST be rejected (503 busy), NOT oversubscribed!
    const c2Resp = await connectClient(hub);
    expect(c2Resp.status).toBe(503);

    // 4. Client 1's data tunnel closes -> slot MUST be released on the live node so Client 3 is admitted!
    agentTunnelWs.close();
    await new Promise((r) => setTimeout(r, 5));
    const c3Resp = await connectClient(hub);
    expect(c3Resp.status).toBe(101);

    c3Resp.webSocket?.close();
    agent2.ws.close();
  });

  test("stale replaced agent socket cannot hijack or resolve pending probes belonging to the new socket", async () => {
    const hub = makeHub();
    const agent1 = await connectAgent(hub, "mac-01", 2);

    // Replace agent1 with agent2 while holding a reference to agent1's server-side message handler.
    const agent2 = await connectAgent(hub, "mac-01", 2);

    // Trigger a probe on agent2.
    const probeReq = hub.fetch(
      new Request("http://hub/mesh/probe", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          node_ids: ["mac-01"],
          force: true,
          probes: [{ name: "xcode", kind: "which", bin: "xcodebuild" }],
        }),
      }),
    );
    await new Promise((r) => setTimeout(r, 5));
    const probeMsg = agent2.inbox.find((m) => m.type === "probe");
    expect(probeMsg).toBeDefined();

    // Simulate a late/in-flight message from the replaced socket (agent1's server-side peer)
    // claiming xcode is MISSING, followed by agent2's real positive result.
    agent1.ws.peer.emit("message", {
      data: JSON.stringify({
        type: "probe_result",
        probe_id: probeMsg.probe_id,
        results: [{ name: "xcode", matched: false, duration_ms: 1, reason: "stale socket" }],
      }),
    });
    agent2.ws.send(
      JSON.stringify({
        type: "probe_result",
        probe_id: probeMsg.probe_id,
        results: [{ name: "xcode", matched: true, duration_ms: 2, value: "/usr/bin/xcodebuild" }],
      }),
    );

    const probeResp = await probeReq;
    expect(probeResp.status).toBe(200);
    const body = (await probeResp.json()) as { reports: Array<{ results: Array<{ matched: boolean }> }> };
    expect(body.reports[0]?.results[0]?.matched).toBe(true);
    agent2.ws.close();
  });

  test("re-registering an existing socket under a different node_id does not leave a ghost agent", async () => {
    const hub = makeHub();
    const agent = await connectAgent(hub, "mac-01", 1);

    // Same socket attempts to register as a second node_id.
    agent.ws.send(
      JSON.stringify({
        type: "register",
        capabilities: makeCaps("mac-02", 1),
        telemetry: makeTelemetry(0),
      }),
    );
    agent.ws.close();
    await new Promise((r) => setTimeout(r, 5));

    // After closing the single socket, NO node may remain online.
    const nodesResp = await hub.fetch(new Request("http://hub/mesh/nodes"));
    const data = (await nodesResp.json()) as { nodes: Array<{ node_id: string; online: boolean }> };
    const onlineNodes = data.nodes.filter((n) => n.online);
    expect(onlineNodes.length).toBe(0);
  });
});
