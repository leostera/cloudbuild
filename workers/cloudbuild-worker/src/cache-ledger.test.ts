import { Database } from "bun:sqlite";
import { describe, expect, mock, test } from "bun:test";
import { blake3 } from "@noble/hashes/blake3.js";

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

const { CacheLedger } = await import("./cache-ledger.ts");
const { handleVfsApiRequest } = await import("./vfs-api.ts");
const { toHex } = await import("./vfs-manifest.ts");

if (typeof (globalThis as any).FixedLengthStream === "undefined") {
  (globalThis as any).FixedLengthStream = class FixedLengthStream extends TransformStream {
    constructor(_len: number) {
      super();
    }
  };
}

function encodeManifest(hashes: Uint8Array[]): Uint8Array {
  const parts: Uint8Array[] = [];
  const pushU8 = (v: number) => parts.push(new Uint8Array([v]));
  const pushU32 = (v: number) => {
    const b = new ArrayBuffer(4);
    new DataView(b).setUint32(0, v, true);
    parts.push(new Uint8Array(b));
  };
  const pushU64 = (v: number) => {
    const b = new ArrayBuffer(8);
    new DataView(b).setBigUint64(0, BigInt(v), true);
    parts.push(new Uint8Array(b));
  };

  parts.push(new TextEncoder().encode("CCFS0003"));
  pushU64(1 + hashes.length);
  pushU64(1);
  pushU64(1);
  pushU32(0o755);
  pushU32(0);
  pushU32(0);
  pushU32(0);
  pushU8(0);

  hashes.forEach((h, i) => {
    const name = new TextEncoder().encode(`f${i}`);
    pushU64(i + 2);
    pushU64(1);
    pushU32(0o644);
    pushU32(0);
    pushU32(0);
    pushU32(name.byteLength);
    parts.push(name);
    pushU8(1);
    parts.push(h);
    pushU8(0);
    pushU64(0);
    pushU64(10);
  });

  const total = parts.reduce((s, p) => s + p.byteLength, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

class SqliteStorageAdapter {
  db: Database;
  private alarm: number | null = null;
  private inTx = false;

  constructor(db: Database) {
    this.db = db;
  }

  sql = {
    exec: <T = Record<string, unknown>>(query: string, ...bindings: unknown[]) => {
      const trimmed = query.trim();
      const upper = trimmed.toUpperCase();
      if (trimmed.includes(";") && upper.startsWith("CREATE ")) {
        this.db.exec(trimmed);
        return { toArray: () => [] as T[], one: () => undefined as unknown as T, rowsWritten: 0 };
      }
      const stmt = this.db.query(trimmed);
      if (upper.startsWith("SELECT") || upper.startsWith("PRAGMA") || upper.startsWith("WITH")) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows, one: () => rows[0] as T, rowsWritten: 0 };
      }
      const res = stmt.run(...(bindings as any[]));
      return {
        toArray: () => [] as T[],
        one: () => undefined as unknown as T,
        rowsWritten: res.changes,
      };
    },
  };

  transactionSync<T>(fn: () => T): T {
    if (this.inTx) return fn();
    this.inTx = true;
    this.db.exec("BEGIN");
    try {
      const res = fn();
      this.db.exec("COMMIT");
      return res;
    } catch (e) {
      this.db.exec("ROLLBACK");
      throw e;
    } finally {
      this.inTx = false;
    }
  }

  async getAlarm(): Promise<number | null> {
    return this.alarm;
  }
  async setAlarm(ts: number): Promise<void> {
    this.alarm = ts;
  }
}

interface PendingOp {
  keys: string[];
  resolve: () => void;
  reject: (err: Error) => void;
}

class ControllableR2 {
  objects = new Map<string, { bytes: Uint8Array; etag: string; uploaded: Date }>();
  private seq = 1;
  private multipart = new Map<string, Map<number, Uint8Array>>();
  suspendBlobDeletes = false;
  suspendRootDeletes = false;
  pendingBlobDelete: PendingOp | null = null;
  pendingRootDelete: PendingOp | null = null;

  async put(key: string, value: Uint8Array | ReadableStream<Uint8Array>) {
    let bytes: Uint8Array;
    if (value instanceof Uint8Array) {
      bytes = new Uint8Array(value);
    } else {
      const chunks: Uint8Array[] = [];
      const reader = value.getReader();
      for (;;) {
        const { done, value: c } = await reader.read();
        if (done) break;
        if (c) chunks.push(c);
      }
      const total = chunks.reduce((s, c) => s + c.byteLength, 0);
      bytes = new Uint8Array(total);
      let off = 0;
      for (const c of chunks) {
        bytes.set(c, off);
        off += c.byteLength;
      }
    }
    const etag = `etag-${this.seq++}`;
    this.objects.set(key, { bytes, etag, uploaded: new Date() });
    return { etag, size: bytes.byteLength };
  }

  async head(key: string) {
    const o = this.objects.get(key);
    return o ? { size: o.bytes.byteLength, etag: o.etag, uploaded: o.uploaded } : null;
  }

  async get(key: string) {
    const o = this.objects.get(key);
    if (!o) return null;
    const copy = new Uint8Array(o.bytes);
    return {
      size: copy.byteLength,
      etag: o.etag,
      uploaded: o.uploaded,
      body: new ReadableStream({
        start(c) {
          c.enqueue(copy);
          c.close();
        },
      }),
      arrayBuffer: async () => copy.buffer.slice(copy.byteOffset, copy.byteOffset + copy.byteLength),
    };
  }

  async delete(keyOrKeys: string | string[]) {
    const keys = Array.isArray(keyOrKeys) ? keyOrKeys : [keyOrKeys];
    if (keys.length === 0) return;
    if (this.suspendBlobDeletes && keys.some((k) => k.startsWith("b/"))) {
      await new Promise<void>((resolve, reject) => {
        this.pendingBlobDelete = { keys, resolve, reject };
      });
    } else if (this.suspendRootDeletes && keys.some((k) => k.startsWith("m/"))) {
      await new Promise<void>((resolve, reject) => {
        this.pendingRootDelete = { keys, resolve, reject };
      });
    }
    for (const k of keys) this.objects.delete(k);
  }

  async list(opts?: { prefix?: string }) {
    const prefix = opts?.prefix ?? "";
    const objects = [...this.objects.entries()]
      .filter(([k]) => k.startsWith(prefix))
      .map(([key, o]) => ({ key, size: o.bytes.byteLength, uploaded: o.uploaded }));
    return { objects, truncated: false };
  }

  async createMultipartUpload(key: string) {
    const uploadId = `mp-${this.seq++}`;
    this.multipart.set(`${key}:${uploadId}`, new Map());
    return { uploadId };
  }

  resumeMultipartUpload(key: string, uploadId: string) {
    const mpKey = `${key}:${uploadId}`;
    return {
      uploadPart: async (partNumber: number, body: ReadableStream<Uint8Array> | Uint8Array) => {
        const parts = this.multipart.get(mpKey)!;
        const bytes =
          body instanceof Uint8Array
            ? new Uint8Array(body)
            : new Uint8Array(await new Response(body).arrayBuffer());
        parts.set(partNumber, bytes);
        return { partNumber, etag: `part-${partNumber}` };
      },
      complete: async (partList: { partNumber: number; etag: string }[]) => {
        const parts = this.multipart.get(mpKey)!;
        const ordered = partList.map((p) => parts.get(p.partNumber)!);
        const total = ordered.reduce((s, c) => s + c.byteLength, 0);
        const merged = new Uint8Array(total);
        let off = 0;
        for (const c of ordered) {
          merged.set(c, off);
          off += c.byteLength;
        }
        await this.put(key, merged);
        this.multipart.delete(mpKey);
      },
    };
  }
}

async function flush() {
  for (let i = 0; i < 10; i++) await Promise.resolve();
}

async function setup() {
  const db = new Database(":memory:");
  const r2 = new ControllableR2();
  const storage = new SqliteStorageAdapter(db);
  let ready = Promise.resolve();
  const ctx = {
    storage,
    blockConcurrencyWhile: (fn: () => Promise<void>) => {
      ready = fn();
      return ready;
    },
  };
  const ledger = new CacheLedger(ctx as any, {
    ARTIFACTS: r2 as any,
    CLOUDCACHE_TEST_CLOCK: "1",
    CLOUDCACHE_TEST_GRACE_MS: "1000",
    RETENTION_DAYS: "1",
  });
  await ready;
  await ledger.ensureIndexed();
  const env: any = { ARTIFACTS: r2, CACHE_LEDGER: { getByName: () => ledger } };
  return { db, r2, ledger, env };
}

describe("CacheLedger + vfs-api deep async GC interleavings", () => {
  test("slow upload crossing grace window cannot become phantom live blob when sweepBlobs deletes it", async () => {
    const { db, r2, ledger } = await setup();
    const body = new TextEncoder().encode("slow-upload-blob");
    const hex = toHex(blake3(body));

    const token = await (ledger as any).beginUpload("b", hex);
    ledger.advanceClock(5_000);

    r2.suspendBlobDeletes = true;
    const gcTask = ledger.collect();
    await flush();
    expect(r2.pendingBlobDelete).not.toBeNull();

    await r2.put(`b/${hex}`, body);
    await (ledger as any).finishUpload("b", hex, body.byteLength, token);

    r2.pendingBlobDelete!.resolve();
    r2.pendingBlobDelete = null;
    await gcTask;

    const row = db
      .query("SELECT state FROM blobs WHERE ns = 'b' AND hash = ?")
      .get(hex) as { state: string } | null;
    if (row?.state === "live") {
      expect(r2.objects.has(`b/${hex}`)).toBe(true);
    }
  });

  test("stale finishUpload after completed GC sweep + new uploader ABA cannot mark absent blob live", async () => {
    const { db, r2, ledger } = await setup();
    const body = new TextEncoder().encode("aba-upload-blob");
    const hex = toHex(blake3(body));

    const tok1 = await (ledger as any).beginUpload("b", hex);
    await r2.put(`b/${hex}`, body);

    ledger.advanceClock(5_000);
    await ledger.collect();
    expect(r2.objects.has(`b/${hex}`)).toBe(false);

    await (ledger as any).beginUpload("b", hex);
    expect(r2.objects.has(`b/${hex}`)).toBe(false);

    await (ledger as any).finishUpload("b", hex, body.byteLength, tok1);

    const row = db
      .query("SELECT state FROM blobs WHERE ns = 'b' AND hash = ?")
      .get(hex) as { state: string } | null;
    expect(row?.state).not.toBe("live");
  });

  test("multipart /complete waits for an in-flight GC deletion before writing final blob", async () => {
    const { db, r2, ledger, env } = await setup();
    const body = new TextEncoder().encode("multipart-blob-payload");
    const hex = toHex(blake3(body));

    const startResp = await handleVfsApiRequest(
      new Request(`http://local/api/mp/${hex}/start`, { method: "POST" }),
      env,
      `/api/mp/${hex}/start`,
    );
    expect(startResp.status).toBe(200);
    const { uploadId } = (await startResp.json()) as { uploadId: string };
    const enc = encodeURIComponent(uploadId);
    const partResp = await handleVfsApiRequest(
      new Request(`http://local/api/mp/${hex}/${enc}/1`, { method: "PUT", body }),
      env,
      `/api/mp/${hex}/${enc}/1`,
    );
    expect(partResp.status).toBe(200);

    ledger.advanceClock(5_000);
    r2.suspendBlobDeletes = true;
    const gcTask = ledger.collect();
    await flush();
    expect(r2.pendingBlobDelete).not.toBeNull();

    const completeTask = handleVfsApiRequest(
      new Request(`http://local/api/mp/${hex}/${enc}/complete`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ parts: [{ partNumber: 1, etag: "part-1" }] }),
      }),
      env,
      `/api/mp/${hex}/${enc}/complete`,
    );
    await new Promise((r) => setTimeout(r, 30));

    r2.pendingBlobDelete!.resolve();
    r2.pendingBlobDelete = null;
    await gcTask;
    const completeResp = await completeTask;
    expect(completeResp.status).toBe(200);

    const row = db
      .query("SELECT state FROM blobs WHERE ns = 'b' AND hash = ?")
      .get(hex) as { state: string } | null;
    expect(row?.state).toBe("live");
    expect(r2.objects.has(`b/${hex}`)).toBe(true);
  });

  test("rejected 409 publish on an already-live root must not clobber or delete the live root in R2", async () => {
    const { r2, env } = await setup();
    const blob = new TextEncoder().encode("live-root-blob");
    const rawHash = blake3(blob);
    const hex = toHex(rawHash);
    const missingHash = blake3(new TextEncoder().encode("missing-blob"));

    expect(
      (
        await handleVfsApiRequest(
          new Request(`http://local/api/b/${hex}`, { method: "PUT", body: blob }),
          env,
          `/api/b/${hex}`,
        )
      ).status,
    ).toBe(200);
    expect(
      (
        await handleVfsApiRequest(
          new Request("http://local/api/m/pnpm-live", {
            method: "PUT",
            body: encodeManifest([rawHash]),
          }),
          env,
          "/api/m/pnpm-live",
        )
      ).status,
    ).toBe(200);

    const conflict = await handleVfsApiRequest(
      new Request("http://local/api/m/pnpm-live", {
        method: "PUT",
        body: encodeManifest([missingHash]),
      }),
      env,
      "/api/m/pnpm-live",
    );
    expect(conflict.status).toBe(409);

    expect(r2.objects.has("m/pnpm-live")).toBe(true);
    const getResp = await handleVfsApiRequest(
      new Request("http://local/api/m/pnpm-live", { method: "GET" }),
      env,
      "/api/m/pnpm-live",
    );
    expect(getResp.status).toBe(200);
  });

  test("republishing a root concurrently with GC root expiry delete does not lose the newly published root", async () => {
    const { r2, ledger, env } = await setup();
    const blob = new TextEncoder().encode("root-expiry-race-blob");
    const rawHash = blake3(blob);
    const hex = toHex(rawHash);
    const manifest = encodeManifest([rawHash]);

    await handleVfsApiRequest(
      new Request(`http://local/api/b/${hex}`, { method: "PUT", body: blob }),
      env,
      `/api/b/${hex}`,
    );
    await handleVfsApiRequest(
      new Request("http://local/api/m/pnpm-race", { method: "PUT", body: manifest }),
      env,
      "/api/m/pnpm-race",
    );

    ledger.advanceClock(2 * 24 * 60 * 60 * 1000);
    await ledger.has("b", [hex]);

    r2.suspendRootDeletes = true;
    const gcTask = ledger.collect();
    await flush();
    expect(r2.pendingRootDelete).not.toBeNull();

    const republishTask = handleVfsApiRequest(
      new Request("http://local/api/m/pnpm-race", { method: "PUT", body: manifest }),
      env,
      "/api/m/pnpm-race",
    );
    await flush();

    r2.pendingRootDelete!.resolve();
    r2.pendingRootDelete = null;
    await gcTask;
    const repubResp = await republishTask;
    expect(repubResp.status).toBe(200);

    const getResp = await handleVfsApiRequest(
      new Request("http://local/api/m/pnpm-race", { method: "GET" }),
      env,
      "/api/m/pnpm-race",
    );
    expect(getResp.status).toBe(200);
  });
});
