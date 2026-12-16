import { Database } from "bun:sqlite";
import { describe, expect, mock, test } from "bun:test";

// Minimal Cloudflare Durable Object SQLite + WebSocketPair + fault-injecting R2 harness.
function makeSqlStorage() {
  const db = new Database(":memory:");
  return {
    db,
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const trimmed = query.trim().toUpperCase();
      if (
        trimmed.startsWith("CREATE ") ||
        trimmed.startsWith("ALTER ") ||
        trimmed.startsWith("DROP ") ||
        (query.includes(";") && !trimmed.startsWith("SELECT"))
      ) {
        db.exec(query);
        return { toArray: () => [] as T[], rowsWritten: 0 };
      }
      const stmt = db.query(query);
      if (trimmed.startsWith("SELECT") || trimmed.includes("RETURNING")) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows, rowsWritten: 0 };
      }
      const res = stmt.run(...(bindings as any[]));
      return { toArray: () => [] as T[], rowsWritten: Number(res.changes ?? 0) };
    },
  };
}

class FaultR2 {
  readonly objects = new Map<string, Uint8Array>();
  putDelayGate: (() => Promise<void>) | null = null;
  failNextPutKey: string | null = null;

  async put(key: string, value: ArrayBuffer | Uint8Array | string): Promise<void> {
    if (this.putDelayGate) {
      await this.putDelayGate();
    }
    if (this.failNextPutKey && key.startsWith(this.failNextPutKey)) {
      this.failNextPutKey = null;
      throw new Error(`injected R2 put failure for ${key}`);
    }
    const bytes =
      typeof value === "string"
        ? new TextEncoder().encode(value)
        : value instanceof Uint8Array
          ? new Uint8Array(value)
          : new Uint8Array(value);
    this.objects.set(key, bytes);
  }

  async get(key: string) {
    const bytes = this.objects.get(key);
    if (!bytes) return null;
    const copy = new Uint8Array(bytes);
    return {
      size: copy.byteLength,
      async arrayBuffer() {
        return copy.buffer.slice(copy.byteOffset, copy.byteOffset + copy.byteLength);
      },
      async text() {
        return new TextDecoder().decode(copy);
      },
    };
  }

  async head(key: string) {
    const bytes = this.objects.get(key);
    if (!bytes) return null;
    return { size: bytes.byteLength };
  }

  async delete(key: string): Promise<void> {
    this.objects.delete(key);
  }
}

type Listener = (ev: any) => void;
class MockSocket {
  peer!: MockSocket;
  accepted = false;
  closed = false;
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
    for (const fn of [...(this.listeners.get(type) ?? [])]) fn(ev);
  }
  send(data: string | ArrayBuffer) {
    if (this.closed || this.peer.closed) throw new Error("socket closed");
    queueMicrotask(() => this.peer.emit("message", { data }));
  }
  close(code = 1000, reason = "") {
    if (this.closed) return;
    this.closed = true;
    queueMicrotask(() => {
      this.emit("close", { code, reason });
      if (!this.peer.closed) {
        this.peer.closed = true;
        this.peer.emit("close", { code, reason });
      }
    });
  }
}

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
(globalThis as any).Response = CfResponse;

mock.module("cloudflare:workers", () => ({
  DurableObject: class DurableObject<E = unknown> {
    ctx: any;
    env: E;
    constructor(ctx: any, env: E) {
      this.ctx = ctx;
      this.env = env;
    }
  },
}));

const { JobHub } = await import("./job-hub.ts");
const { sha256Hex } = await import("./r2-storage.ts");

function makeJobHub(opts?: {
  r2?: FaultR2;
  meshFetch?: (req: Request) => Promise<Response>;
  keystone?: any;
}) {
  const sql = makeSqlStorage();
  const waitPromises: Promise<unknown>[] = [];
  const ctx = {
    storage: { sql },
    blockConcurrencyWhile: (fn: () => Promise<void>) => {
      void fn();
    },
    waitUntil: (p: Promise<unknown>) => {
      waitPromises.push(p.catch(() => {}));
    },
  };
  const r2 = opts?.r2 ?? new FaultR2();
  const env: any = {
    ARTIFACTS: r2,
    CLOUDBUILD_TOKEN: "test-secret-token",
    KEYSTONE: opts?.keystone,
    MESH_HUB: {
      getByName: () => ({
        fetch:
          opts?.meshFetch ??
          (async () => new Response("no nodes", { status: 503 })),
      }),
    },
  };
  const hub = new JobHub(ctx as any, env);
  return { hub, r2, sql, waitPromises };
}

describe("JobHub upload single-write, requestState atomicity, and job lifecycle races", () => {
  test("concurrent PUT /internal/uploads/put/:token enforces single-write and keeps SQLite sha256 coherent with R2", async () => {
    const r2 = new FaultR2();
    const { hub, sql } = makeJobHub({ r2 });

    const createdResp = await hub.fetch(
      new Request("http://jobs/internal/uploads/create", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          origin: "https://example.test",
          filename: "src.tar.gz",
          expected_size: 4,
        }),
      }),
    );
    const created = (await createdResp.json()) as {
      artifact_id: string;
      r2_key: string;
      upload_target: { path: string };
    };
    const token = created.upload_target.path.slice("/uploads/".length);

    // Pause both concurrent PUTs at R2 put so both race past the initial check.
    let releaseFirst!: () => void;
    let releaseSecond!: () => void;
    let putCount = 0;
    const firstGate = new Promise<void>((r) => (releaseFirst = r));
    const secondGate = new Promise<void>((r) => (releaseSecond = r));
    r2.putDelayGate = async () => {
      putCount++;
      if (putCount === 1) await firstGate;
      else await secondGate;
    };

    const p1 = hub.fetch(
      new Request(`http://jobs/internal/uploads/put/${token}`, {
        method: "PUT",
        body: "AAAA",
      }),
    );
    const p2 = hub.fetch(
      new Request(`http://jobs/internal/uploads/put/${token}`, {
        method: "PUT",
        body: "BBBB",
      }),
    );

    await new Promise((r) => setTimeout(r, 10));
    releaseFirst();
    await new Promise((r) => setTimeout(r, 10));
    releaseSecond();

    const [r1, r2Resp] = await Promise.all([p1, p2]);
    const statuses = [r1.status, r2Resp.status].sort();
    // Single-write invariant: exactly one 201 and one 409 Conflict!
    expect(statuses).toEqual([201, 409]);

    // And the bytes stored in R2 MUST match the sha256_hex recorded in SQLite!
    const row = sql.db
      .query("SELECT sha256_hex FROM uploads WHERE upload_id = ?")
      .get(created.artifact_id) as { sha256_hex: string };
    const storedBytes = r2.objects.get(created.r2_key)!;
    expect(await sha256Hex(storedBytes)).toBe(row.sha256_hex);
  });

  test("cancelJob during async MESH_HUB routing prevents spawning a zombie remote build", async () => {
    let resolveRoute!: (resp: Response) => void;
    const routeGate = new Promise<Response>((r) => (resolveRoute = r));
    let execRunCalls = 0;

    const { hub, waitPromises } = makeJobHub({
      meshFetch: () => routeGate,
    });

    const submitResp = await hub.fetch(
      new Request("http://jobs/internal/jobs/submit", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ command: ["cargo", "test"] }),
      }),
    );
    const job = (await submitResp.json()) as { job_id: string; status: string };
    expect(job.status).toBe("working");

    // Cancel while executeJob is still awaiting MESH_HUB.fetch().
    const cancelResp = await hub.fetch(
      new Request(`http://jobs/internal/jobs/${job.job_id}/cancel`, { method: "POST" }),
    );
    expect(cancelResp.status).toBe(200);

    // Now MESH_HUB resolves with a live WebSocket pair to a remote node.
    const clientWs = new MockSocket();
    const serverWs = new MockSocket();
    clientWs.peer = serverWs;
    serverWs.peer = clientWs;
    serverWs.addEventListener("message", (ev) => {
      const msg = JSON.parse(String(ev.data));
      if (msg.method === "host.info") {
        serverWs.send(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { os: "linux" } }));
      } else if (msg.method === "exec.run") {
        execRunCalls++;
        serverWs.send(
          JSON.stringify({
            jsonrpc: "2.0",
            id: msg.id,
            result: { build_id: "b-zombie", exit_code: 0, duration_ms: 5 },
          }),
        );
      }
    });
    resolveRoute(
      new CfResponse(null, {
        status: 101,
        headers: { "X-Cloudbuild-Routed-To": "mac-01" },
        webSocket: clientWs,
      }),
    );

    await Promise.all(waitPromises);
    // Remote build MUST NEVER have been spawned after cancellation!
    expect(execRunCalls).toBe(0);
    expect(clientWs.closed).toBe(true);
  });

  test("maxJobTimeoutSecs watchdog failure is classified as failed (-32008), not cancelled by client", async () => {
    const origSetTimeout = globalThis.setTimeout;
    // Compress the 30_000ms watchdog timeout to 15ms so the test runs deterministically in <50ms.
    (globalThis as any).setTimeout = (fn: (...args: any[]) => void, ms?: number, ...args: any[]) =>
      origSetTimeout(fn, ms && ms >= 30_000 ? 15 : ms, ...args);

    try {
      const { hub, waitPromises } = makeJobHub({
        meshFetch: async () => {
          const clientWs = new MockSocket();
          const serverWs = new MockSocket();
          clientWs.peer = serverWs;
          serverWs.peer = clientWs;
          serverWs.addEventListener("message", (ev) => {
            const msg = JSON.parse(String(ev.data));
            if (msg.method === "host.info") {
              serverWs.send(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { os: "linux" } }));
            }
            // Intentionally never reply to exec.run so the timeout watchdog fires and closes ws!
          });
          return new CfResponse(null, {
            status: 101,
            headers: { "X-Cloudbuild-Routed-To": "linux-01" },
            webSocket: clientWs,
          });
        },
      });

      const submitResp = await hub.fetch(
        new Request("http://jobs/internal/jobs/submit", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ command: ["sleep", "999"] }),
        }),
      );
      const created = (await submitResp.json()) as { job_id: string };
      await Promise.all(waitPromises);

      const finalResp = await hub.fetch(new Request(`http://jobs/internal/jobs/${created.job_id}`));
      const finalJob = (await finalResp.json()) as {
        status: string;
        status_message: string;
        error: { code: number; message: string } | null;
      };
      expect(finalJob.status).toBe("failed");
      expect(finalJob.error?.code).toBe(-32008);
    } finally {
      (globalThis as any).setTimeout = origSetTimeout;
    }
  });

  test("cancelJob racing with executeJob failure never fires duplicate callbacks or overwrites terminal state", async () => {
    let callbackCount = 0;
    const origFetch = globalThis.fetch;
    (globalThis as any).fetch = async (url: string | URL | Request) => {
      if (String(url).startsWith("https://callback.test/")) {
        callbackCount++;
        return new Response("ok", { status: 200 });
      }
      return origFetch(url as any);
    };

    try {
      let resolveRoute!: (resp: Response) => void;
      const routeGate = new Promise<Response>((r) => (resolveRoute = r));
      const { hub, waitPromises } = makeJobHub({
        meshFetch: () => routeGate,
      });

      const submitResp = await hub.fetch(
        new Request("http://jobs/internal/jobs/submit", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            command: ["cargo", "check"],
            callback_url: "https://callback.test/hook",
          }),
        }),
      );
      const job = (await submitResp.json()) as { job_id: string };

      // Cancel while routing is still pending -> job transitions to terminal `cancelled`.
      const cancelResp = await hub.fetch(
        new Request(`http://jobs/internal/jobs/${job.job_id}/cancel`, { method: "POST" }),
      );
      expect(cancelResp.status).toBe(200);

      // Now routing rejects with 503 -> executeJob calls finishJob on an ALREADY-TERMINAL job!
      resolveRoute(new Response("all nodes offline", { status: 503 }));
      await Promise.all(waitPromises);

      const finalResp = await hub.fetch(new Request(`http://jobs/internal/jobs/${job.job_id}`));
      const finalJob = (await finalResp.json()) as { status: string };
      expect(finalJob.status).toBe("cancelled");
      // Terminal job transition MUST fire at most one webhook (never a second callback after cancel)!
      expect(callbackCount).toBe(0);
    } finally {
      (globalThis as any).fetch = origFetch;
    }
  });

  test("transient R2 put failure in verifyAndConsumeRequestState does not burn single-use requestState or tear staging objects", async () => {
    const r2 = new FaultR2();
    const { hub } = makeJobHub({ r2 });

    const createReqResp = await hub.fetch(
      new Request("http://jobs/internal/request-state/create", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          origin: "https://example.test",
          tool_name: "cloudbuild_run_job",
          arguments: { command: ["cargo", "test"] },
          principal: "user-1",
          files: [
            { fileId: "f1", name: "a.bin", mimeType: "application/octet-stream", size: 3, ephemeral: true },
            { fileId: "f2", name: "b.bin", mimeType: "application/octet-stream", size: 3, ephemeral: true },
          ],
        }),
      }),
    );
    const reqState = (await createReqResp.json()) as {
      requestState: string;
      uploads: Array<{ fileId: string; path: string }>;
    };

    for (const u of reqState.uploads) {
      const token = u.path.slice("/uploads/".length);
      const putResp = await hub.fetch(
        new Request(`http://jobs/internal/uploads/put/${token}`, {
          method: "PUT",
          body: u.fileId === "f1" ? "111" : "222",
        }),
      );
      expect(putResp.status).toBe(201);
    }

    // Inject transient R2 failure when finalizing the ephemeral object.
    r2.failNextPutKey = "ephemeral/";
    const firstVerify = await hub.fetch(
      new Request("http://jobs/internal/request-state/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          request_state: reqState.requestState,
          tool_name: "cloudbuild_run_job",
          arguments: { command: ["cargo", "test"] },
          principal: "user-1",
        }),
      }),
    );
    expect(firstVerify.status).toBe(500);

    // Retry after R2 recovers MUST succeed (requestState not burned, staging objects intact)!
    const secondVerify = await hub.fetch(
      new Request("http://jobs/internal/request-state/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          request_state: reqState.requestState,
          tool_name: "cloudbuild_run_job",
          arguments: { command: ["cargo", "test"] },
          principal: "user-1",
        }),
      }),
    );
    expect(secondVerify.status).toBe(200);
    const body = (await secondVerify.json()) as { ok: boolean; file_uploads?: Record<string, string> };
    expect(body.ok).toBe(true);
    expect(Object.keys(body.file_uploads ?? {}).sort()).toEqual(["f1", "f2"]);
  });
});
