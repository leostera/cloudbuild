import { DurableObject } from "cloudflare:workers";

import { blake3Hex } from "./blake3.ts";
import type { WorkerEnv } from "./build-box.ts";
import { encodeProbesHeader } from "./mesh-router.ts";
import { DEFAULT_CLUSTER_CONFIG, getClusterConfig } from "./metadata.ts";
import {
  bytesToBase64Url,
  canonicalHashHex,
  getR2PresignConfig,
  MAX_UPLOAD_BYTES,
  presignR2Url,
  sha256Base64Url,
  sha256Hex,
  signToken,
  verifyToken,
  type JobArtifactRecord,
  type JobRecord,
  type JobStatus,
  type SubmitJobInput,
} from "./r2-storage.ts";

export const DEFAULT_UPLOAD_TTL_SECS = 900; // 15 min
export const DEFAULT_JOB_TTL_MS = 60 * 60 * 1000; // 1 hour
export const DEFAULT_POLL_INTERVAL_MS = 1500;
const CHUNK_SIZE = 256 * 1024;
const FRAME_VERSION = 1;
const FRAME_KIND_BLOB = 1;
const FRAME_KIND_ARTIFACT = 2;
const MAX_INLINE_LOG_TAIL = 16 * 1024;

export interface UploadRecord {
  upload_id: string;
  r2_key: string;
  filename: string;
  mime_type: string;
  expected_size: number | null;
  actual_size: number | null;
  sha256_hex: string | null;
  sha256_b64url: string | null;
  confirmed: boolean;
  consumed: boolean;
  ephemeral: boolean;
  cleaned: boolean;
  created_at: string;
  expires_at: string;
}

export interface CreateUploadInput {
  origin: string;
  filename?: string;
  mime_type?: string;
  expected_size?: number | null;
  ttl_secs?: number;
  ephemeral?: boolean;
}

export interface UploadTokenPayload {
  kind: "upload";
  upload_id: string;
  exp: number;
}

export interface RequestStateTokenPayload {
  kind: "request_state";
  state_id: string;
  exp: number;
}

interface ActiveRun {
  ws: WebSocket;
  buildId: string | null;
  cancelled: boolean;
  timedOut: boolean;
}

function guessMimeType(name: string): string {
  const lower = name.toLowerCase();
  if (lower.endsWith(".tar.gz") || lower.endsWith(".tgz") || lower.endsWith(".gz")) {
    return "application/gzip";
  }
  if (lower.endsWith(".tar.zst") || lower.endsWith(".zst")) return "application/zstd";
  if (lower.endsWith(".zip")) return "application/zip";
  if (lower.endsWith(".tar")) return "application/x-tar";
  if (lower.endsWith(".json")) return "application/json";
  if (lower.endsWith(".txt") || lower.endsWith(".log") || lower.endsWith(".md")) {
    return "text/plain; charset=utf-8";
  }
  if (lower.endsWith(".js") || lower.endsWith(".mjs")) return "text/javascript";
  if (lower.endsWith(".css")) return "text/css";
  if (lower.endsWith(".html")) return "text/html";
  if (lower.endsWith(".wasm")) return "application/wasm";
  if (lower.endsWith(".png")) return "image/png";
  if (lower.endsWith(".svg")) return "image/svg+xml";
  return "application/octet-stream";
}

function encodeBinaryFrame(kind: number, streamId: number, payload: Uint8Array): ArrayBuffer {
  const out = new Uint8Array(6 + payload.byteLength);
  out[0] = FRAME_VERSION;
  out[1] = kind;
  const view = new DataView(out.buffer);
  view.setUint32(2, streamId, false);
  out.set(payload, 6);
  return out.buffer;
}

function decodeBinaryFrame(
  data: ArrayBuffer | Uint8Array,
): { kind: number; streamId: number; payload: Uint8Array } | null {
  const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
  if (bytes.byteLength < 6 || bytes[0] !== FRAME_VERSION) return null;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return {
    kind: bytes[1]!,
    streamId: view.getUint32(2, false),
    payload: bytes.subarray(6),
  };
}

function safeWorkspaceId(raw?: string): string {
  if (raw && /^[a-z0-9][a-z0-9_-]{0,63}$/.test(raw)) return raw;
  return `job-${crypto.randomUUID().slice(0, 12)}`;
}

function archiveExtension(filename: string, mimeType: string): string {
  const lower = filename.toLowerCase();
  if (lower.endsWith(".tar.gz") || lower.endsWith(".tgz") || mimeType === "application/gzip") {
    return ".tar.gz";
  }
  if (lower.endsWith(".zip") || mimeType === "application/zip") return ".zip";
  if (lower.endsWith(".tar") || mimeType === "application/x-tar") return ".tar";
  return ".tar.gz";
}

function shellEscapePosix(s: string): string {
  return "'" + s.replace(/'/g, "'\\''") + "'";
}

/**
 * Durable Object managing R2-backed uploads, SEP-3635 single-use `requestState`s,
 * SEP-2663 long-running tasks / jobs, live log streaming, and execution via MeshHub.
 */
export class JobHub extends DurableObject<WorkerEnv> {
  private readonly activeRuns = new Map<string, ActiveRun>();
  private readonly completionWaiters = new Map<string, Array<(job: JobRecord) => void>>();
  private readonly inFlightUploads = new Set<string>();
  private readonly cancelledJobs = new Set<string>();

  constructor(ctx: DurableObjectState, env: WorkerEnv) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.initSchema();
    });
  }

  private initSchema(): void {
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS uploads (
        upload_id TEXT PRIMARY KEY,
        r2_key TEXT NOT NULL,
        filename TEXT NOT NULL,
        mime_type TEXT NOT NULL,
        expected_size INTEGER,
        actual_size INTEGER,
        sha256_hex TEXT,
        sha256_b64url TEXT,
        confirmed INTEGER NOT NULL DEFAULT 0,
        consumed INTEGER NOT NULL DEFAULT 0,
        ephemeral INTEGER NOT NULL DEFAULT 1,
        cleaned INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        expires_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS request_states (
        state_id TEXT PRIMARY KEY,
        tool_name TEXT NOT NULL,
        args_hash TEXT NOT NULL,
        principal TEXT NOT NULL,
        file_map_json TEXT NOT NULL,
        consumed INTEGER NOT NULL DEFAULT 0,
        expires_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS jobs (
        job_id TEXT PRIMARY KEY,
        status TEXT NOT NULL,
        status_message TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        routed_to TEXT,
        command_json TEXT NOT NULL,
        exit_code INTEGER,
        duration_ms INTEGER,
        error_json TEXT,
        artifacts_json TEXT NOT NULL DEFAULT '[]',
        input_upload_id TEXT,
        delete_after_job INTEGER NOT NULL DEFAULT 1,
        log_r2_key TEXT,
        log_tail TEXT NOT NULL DEFAULT '',
        log_bytes INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        ttl_ms INTEGER NOT NULL,
        poll_interval_ms INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS job_log_chunks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        stream TEXT NOT NULL,
        text TEXT NOT NULL,
        byte_offset INTEGER NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_job_log_chunks_job ON job_log_chunks (job_id, id);
    `);
  }

  // --- Internal RPC router (called via stub.fetch from Worker / MCP) ---

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    try {
      if (url.pathname === "/internal/uploads/create" && request.method === "POST") {
        const input = (await request.json()) as CreateUploadInput;
        return Response.json(await this.createUpload(input));
      }

      if (url.pathname.startsWith("/internal/uploads/put/") && request.method === "PUT") {
        const token = url.pathname.slice("/internal/uploads/put/".length);
        return this.handleUploadPut(request, token);
      }

      if (url.pathname === "/internal/uploads/inline" && request.method === "POST") {
        const body = (await request.json()) as {
          filename: string;
          mime_type: string;
          data_base64: string;
          ephemeral?: boolean;
        };
        return Response.json(await this.storeInlineUpload(body));
      }

      if (url.pathname === "/internal/request-state/create" && request.method === "POST") {
        const body = (await request.json()) as {
          origin: string;
          tool_name: string;
          arguments: Record<string, unknown>;
          principal: string;
          files: Array<{
            fileId: string;
            name?: string;
            mimeType: string;
            size: number;
            ephemeral?: boolean;
          }>;
        };
        return Response.json(await this.createUploadRequestState(body));
      }

      if (url.pathname === "/internal/request-state/verify" && request.method === "POST") {
        const body = (await request.json()) as {
          request_state: string;
          tool_name: string;
          arguments: Record<string, unknown>;
          principal: string;
          expected_digests?: Record<string, string>;
        };
        return Response.json(await this.verifyAndConsumeRequestState(body));
      }

      if (url.pathname === "/internal/jobs/submit" && request.method === "POST") {
        const input = (await request.json()) as SubmitJobInput;
        return Response.json(await this.submitJob(input));
      }

      if (url.pathname.startsWith("/internal/jobs/") && request.method === "GET") {
        const rest = url.pathname.slice("/internal/jobs/".length);
        if (rest.endsWith("/logs")) {
          const jobId = rest.slice(0, -"/logs".length);
          const offset = Number(url.searchParams.get("offset") ?? "0");
          const limit = Number(url.searchParams.get("limit") ?? "65536");
          return Response.json(await this.getJobLogs(jobId, offset, limit));
        }
        const job = this.getJobRecord(rest);
        if (!job) return Response.json({ error: "job not found" }, { status: 404 });
        return Response.json(job);
      }

      if (
        url.pathname.startsWith("/internal/jobs/") &&
        url.pathname.endsWith("/cancel") &&
        request.method === "POST"
      ) {
        const jobId = url.pathname.slice("/internal/jobs/".length, -"/cancel".length);
        const ok = await this.cancelJob(jobId);
        if (!ok) return Response.json({ error: "job not found" }, { status: 404 });
        return Response.json({ ok: true, job_id: jobId });
      }

      if (url.pathname === "/internal/jobs" && request.method === "GET") {
        const limit = Math.max(1, Math.min(Number(url.searchParams.get("limit") ?? "25"), 100));
        return Response.json({ jobs: this.listJobs(limit) });
      }

      return new Response("not found", { status: 404 });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      return Response.json({ error: msg }, { status: 500 });
    }
  }

  // --- Uploads & SEP-3635 RequestState ---

  private async createUpload(input: CreateUploadInput): Promise<{
    artifact_id: string;
    r2_key: string;
    upload_target: {
      url?: string;
      path?: string;
      method: "PUT";
      headers: Record<string, string>;
      credentials: "omit" | "include";
      expiresAt: string;
    };
    upload_url: string;
    expires_at: string;
  }> {
    if (!this.env.ARTIFACTS) {
      throw new Error("R2 ARTIFACTS bucket is not bound");
    }
    const uploadId = `upl_${crypto.randomUUID().replace(/-/g, "")}`;
    const filename = input.filename || "archive.tar.gz";
    const mimeType = input.mime_type || guessMimeType(filename);
    const ephemeral = input.ephemeral ?? true;
    const ttlSecs = Math.max(60, Math.min(input.ttl_secs ?? DEFAULT_UPLOAD_TTL_SECS, 3600));
    const now = new Date();
    const expMs = now.getTime() + ttlSecs * 1000;
    const expiresAt = new Date(expMs).toISOString();
    const r2Key = `staging/${uploadId}`;

    this.ctx.storage.sql.exec(
      `INSERT INTO uploads (upload_id, r2_key, filename, mime_type, expected_size, ephemeral, created_at, expires_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      uploadId,
      r2Key,
      filename,
      mimeType,
      input.expected_size ?? null,
      ephemeral ? 1 : 0,
      now.toISOString(),
      expiresAt,
    );

    const presignCfg = getR2PresignConfig(this.env);
    if (presignCfg) {
      const signed = await presignR2Url(presignCfg, {
        method: "PUT",
        key: r2Key,
        expiresInSeconds: ttlSecs,
        contentType: mimeType,
      });
      return {
        artifact_id: uploadId,
        r2_key: r2Key,
        upload_target: {
          url: signed.url,
          method: "PUT",
          headers: { "Content-Type": mimeType },
          credentials: "omit",
          expiresAt: signed.expiresAt,
        },
        upload_url: signed.url,
        expires_at: signed.expiresAt,
      };
    }

    const token = await signToken<UploadTokenPayload>(this.env, {
      kind: "upload",
      upload_id: uploadId,
      exp: expMs,
    });
    const path = `/uploads/${token}`;
    const uploadUrl = `${input.origin.replace(/\/+$/, "")}/mcp${path}`;
    return {
      artifact_id: uploadId,
      r2_key: r2Key,
      upload_target: {
        path,
        method: "PUT",
        headers: { "Content-Type": mimeType },
        credentials: "include",
        expiresAt,
      },
      upload_url: uploadUrl,
      expires_at: expiresAt,
    };
  }

  private async handleUploadPut(request: Request, token: string): Promise<Response> {
    if (!this.env.ARTIFACTS) {
      return new Response("R2 ARTIFACTS bucket not configured", { status: 503 });
    }
    const payload = await verifyToken<UploadTokenPayload>(this.env, token);
    if (!payload || payload.kind !== "upload" || payload.exp < Date.now()) {
      return new Response("invalid or expired upload token", { status: 403 });
    }

    const upload = this.getUploadRecord(payload.upload_id);
    if (!upload) {
      return new Response("unknown upload id", { status: 404 });
    }
    if (
      upload.confirmed ||
      upload.consumed ||
      upload.cleaned ||
      this.inFlightUploads.has(upload.upload_id)
    ) {
      // Single-write enforcement (SEP-3635 Staging requirement).
      return new Response("upload target already written", { status: 409 });
    }

    this.inFlightUploads.add(upload.upload_id);
    try {
      const contentLengthHeader = request.headers.get("Content-Length");
      if (contentLengthHeader) {
        const cl = Number(contentLengthHeader);
        if (Number.isFinite(cl)) {
          if (cl > MAX_UPLOAD_BYTES) {
            return new Response("upload exceeds max size", { status: 413 });
          }
          if (upload.expected_size !== null && cl !== upload.expected_size) {
            return new Response(
              `content-length mismatch: expected ${upload.expected_size}, got ${cl}`,
              { status: 400 },
            );
          }
        }
      }

      const bytes = new Uint8Array(await request.arrayBuffer());
      if (bytes.byteLength > MAX_UPLOAD_BYTES) {
        return new Response("upload exceeds max size", { status: 413 });
      }
      if (upload.expected_size !== null && bytes.byteLength !== upload.expected_size) {
        return new Response(
          `size mismatch: expected ${upload.expected_size}, got ${bytes.byteLength}`,
          { status: 400 },
        );
      }

      const digestHex = await sha256Hex(bytes);
      const digestB64u = await sha256Base64Url(bytes);

      // Re-check persisted state before mutating R2 in case the upload was consumed or cleaned.
      const latest = this.getUploadRecord(upload.upload_id);
      if (!latest || latest.confirmed || latest.consumed || latest.cleaned) {
        return new Response("upload target already written", { status: 409 });
      }

      await this.env.ARTIFACTS.put(upload.r2_key, bytes, {
        httpMetadata: { contentType: upload.mime_type },
        customMetadata: {
          upload_id: upload.upload_id,
          filename: upload.filename,
          sha256: digestHex,
        },
      });

      const updateRes = this.ctx.storage.sql.exec(
        `UPDATE uploads
         SET actual_size = ?, sha256_hex = ?, sha256_b64url = ?, confirmed = 1
         WHERE upload_id = ? AND confirmed = 0 AND consumed = 0 AND cleaned = 0`,
        bytes.byteLength,
        digestHex,
        digestB64u,
        upload.upload_id,
      );
      if (updateRes.rowsWritten !== 1) {
        return new Response("upload target already written", { status: 409 });
      }

      return Response.json(
        {
          artifact_id: upload.upload_id,
          size: bytes.byteLength,
          sha256: digestHex,
          digest: { algorithm: "sha-256", value: digestB64u },
        },
        { status: 201 },
      );
    } finally {
      this.inFlightUploads.delete(upload.upload_id);
    }
  }

  private async storeInlineUpload(body: {
    filename: string;
    mime_type: string;
    data_base64: string;
    ephemeral?: boolean;
  }): Promise<{ artifact_id: string; size: number; sha256: string }> {
    if (!this.env.ARTIFACTS) {
      throw new Error("R2 ARTIFACTS bucket not configured");
    }
    const bin = atob(body.data_base64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    const uploadId = `upl_${crypto.randomUUID().replace(/-/g, "")}`;
    const digestHex = await sha256Hex(bytes);
    const digestB64u = await sha256Base64Url(bytes);
    const ephemeral = body.ephemeral ?? true;
    const r2Key = ephemeral ? `ephemeral/${uploadId}` : `cas/${digestHex}`;
    const now = new Date();
    const expiresAt = new Date(now.getTime() + DEFAULT_UPLOAD_TTL_SECS * 1000).toISOString();

    await this.env.ARTIFACTS.put(r2Key, bytes, {
      httpMetadata: { contentType: body.mime_type || guessMimeType(body.filename) },
      customMetadata: { upload_id: uploadId, filename: body.filename, sha256: digestHex },
    });

    this.ctx.storage.sql.exec(
      `INSERT INTO uploads (upload_id, r2_key, filename, mime_type, expected_size, actual_size, sha256_hex, sha256_b64url, confirmed, consumed, ephemeral, created_at, expires_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, 1, ?, ?, ?)`,
      uploadId,
      r2Key,
      body.filename,
      body.mime_type || guessMimeType(body.filename),
      bytes.byteLength,
      bytes.byteLength,
      digestHex,
      digestB64u,
      ephemeral ? 1 : 0,
      now.toISOString(),
      expiresAt,
    );

    return { artifact_id: uploadId, size: bytes.byteLength, sha256: digestHex };
  }

  private async createUploadRequestState(body: {
    origin: string;
    tool_name: string;
    arguments: Record<string, unknown>;
    principal: string;
    files: Array<{
      fileId: string;
      name?: string;
      mimeType: string;
      size: number;
      ephemeral?: boolean;
    }>;
  }): Promise<{
    resultType: "upload_required";
    uploads: Array<{
      fileId: string;
      url?: string;
      path?: string;
      method: "PUT";
      headers: Record<string, string>;
      credentials: "omit" | "include";
      expiresAt: string;
    }>;
    requestState: string;
  }> {
    const stateId = `rst_${crypto.randomUUID().replace(/-/g, "")}`;
    const argsHash = await canonicalHashHex(body.arguments);
    const fileMap: Record<string, string> = {};
    const uploads = [];
    const expMs = Date.now() + (DEFAULT_UPLOAD_TTL_SECS + 300) * 1000;

    for (const f of body.files) {
      const created = await this.createUpload({
        origin: body.origin,
        filename: f.name || "archive.tar.gz",
        mime_type: f.mimeType || "application/octet-stream",
        expected_size: f.size,
        ttl_secs: DEFAULT_UPLOAD_TTL_SECS,
        ephemeral: f.ephemeral ?? true,
      });
      fileMap[f.fileId] = created.artifact_id;
      uploads.push({
        fileId: f.fileId,
        ...created.upload_target,
      });
    }

    this.ctx.storage.sql.exec(
      `INSERT INTO request_states (state_id, tool_name, args_hash, principal, file_map_json, consumed, expires_at)
       VALUES (?, ?, ?, ?, ?, 0, ?)`,
      stateId,
      body.tool_name,
      argsHash,
      body.principal,
      JSON.stringify(fileMap),
      new Date(expMs).toISOString(),
    );

    const requestState = await signToken<RequestStateTokenPayload>(this.env, {
      kind: "request_state",
      state_id: stateId,
      exp: expMs,
    });

    return {
      resultType: "upload_required",
      uploads,
      requestState,
    };
  }

  /**
   * Normative 5-step SEP-3635 retry verification (proved in `spec/jobs_and_uploads.spock`):
   * 1. Verify `requestState` signature, expiry, and unconsumed status (-32602).
   * 2. Verify tool name, canonical arguments hash, and principal (-32602).
   * 3. Confirm staged object exists in R2 with exact declared size & sha-256 (isError: true).
   * 4. Atomically consume `requestState` in DO SQLite (prevents double execution).
   * 5. Finalize staged object from `staging/` to `ephemeral/` or `cas/`.
   */
  private async verifyAndConsumeRequestState(body: {
    request_state: string;
    tool_name: string;
    arguments: Record<string, unknown>;
    principal: string;
    expected_digests?: Record<string, string>;
  }): Promise<
    | { ok: true; file_uploads: Record<string, string> }
    | { ok: false; kind: "invalid_params" | "unconfirmed"; message: string }
  > {
    const payload = await verifyToken<RequestStateTokenPayload>(this.env, body.request_state);
    if (!payload || payload.kind !== "request_state" || payload.exp < Date.now()) {
      return { ok: false, kind: "invalid_params", message: "invalid or expired requestState" };
    }

    const row = this.ctx.storage.sql
      .exec<{
        state_id: string;
        tool_name: string;
        args_hash: string;
        principal: string;
        file_map_json: string;
        consumed: number;
        expires_at: string;
      }>("SELECT * FROM request_states WHERE state_id = ?", payload.state_id)
      .toArray()[0];

    if (!row || row.consumed !== 0 || Date.parse(row.expires_at) < Date.now()) {
      return { ok: false, kind: "invalid_params", message: "requestState unknown, expired, or already consumed" };
    }

    const argsHash = await canonicalHashHex(body.arguments);
    if (
      row.tool_name !== body.tool_name ||
      row.args_hash !== argsHash ||
      row.principal !== body.principal
    ) {
      return {
        ok: false,
        kind: "invalid_params",
        message: "retry tool name, arguments, or principal does not match requestState",
      };
    }

    const fileMap = JSON.parse(row.file_map_json) as Record<string, string>;
    if (!this.env.ARTIFACTS) {
      return { ok: false, kind: "unconfirmed", message: "R2 ARTIFACTS bucket not configured" };
    }

    // Step 3: Confirm every bound file arrived in R2 and check exact size + optional sha-256.
    const verifiedUploads: Array<{ fileId: string; upload: UploadRecord; bytes: Uint8Array; sha256Hex: string; sha256B64u: string }> = [];
    for (const [fileId, uploadId] of Object.entries(fileMap)) {
      if (this.inFlightUploads.has(uploadId)) {
        return { ok: false, kind: "unconfirmed", message: `upload ${fileId} is still in flight` };
      }
      const upload = this.getUploadRecord(uploadId);
      if (!upload || upload.cleaned) {
        return { ok: false, kind: "unconfirmed", message: `upload ${fileId} not found or expired` };
      }
      const obj = await this.env.ARTIFACTS.get(upload.r2_key);
      if (!obj) {
        return { ok: false, kind: "unconfirmed", message: `bytes for ${fileId} have not arrived in storage` };
      }
      if (upload.expected_size !== null && obj.size !== upload.expected_size) {
        await this.env.ARTIFACTS.delete(upload.r2_key);
        return {
          ok: false,
          kind: "unconfirmed",
          message: `size mismatch for ${fileId}: expected ${upload.expected_size}, got ${obj.size}`,
        };
      }
      const bytes = new Uint8Array(await obj.arrayBuffer());
      const digestHex = await sha256Hex(bytes);
      const digestB64u = bytesToBase64Url(
        new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)),
      );
      const expectedDigest = body.expected_digests?.[fileId];
      if (expectedDigest && expectedDigest !== digestB64u) {
        await this.env.ARTIFACTS.delete(upload.r2_key);
        return {
          ok: false,
          kind: "unconfirmed",
          message: `sha-256 digest mismatch for ${fileId}`,
        };
      }
      verifiedUploads.push({ fileId, upload, bytes, sha256Hex: digestHex, sha256B64u: digestB64u });
    }

    // Step 4: Write all finalized objects to immutable `ephemeral/` or `cas/` keys BEFORE consuming
    // requestState so a transient R2 failure never burns the single-use token or tears staging/.
    const finalized: Array<{
      item: (typeof verifiedUploads)[number];
      finalKey: string;
    }> = [];
    for (const item of verifiedUploads) {
      const finalKey = item.upload.ephemeral
        ? `ephemeral/${item.upload.upload_id}`
        : `cas/${item.sha256Hex}`;
      await this.env.ARTIFACTS.put(finalKey, item.bytes, {
        httpMetadata: { contentType: item.upload.mime_type },
        customMetadata: {
          upload_id: item.upload.upload_id,
          filename: item.upload.filename,
          sha256: item.sha256Hex,
        },
      });
      finalized.push({ item, finalKey });
    }

    // Step 5: Atomically consume requestState in DO SQLite (prevents double dispatch) and update
    // upload pointers before deleting `staging/` keys.
    const res = this.ctx.storage.sql.exec(
      "UPDATE request_states SET consumed = 1 WHERE state_id = ? AND consumed = 0",
      payload.state_id,
    );
    if (res.rowsWritten !== 1) {
      return { ok: false, kind: "invalid_params", message: "requestState was already consumed" };
    }

    for (const { item, finalKey } of finalized) {
      this.ctx.storage.sql.exec(
        `UPDATE uploads
         SET r2_key = ?, actual_size = ?, sha256_hex = ?, sha256_b64url = ?, confirmed = 1, consumed = 1
         WHERE upload_id = ?`,
        finalKey,
        item.bytes.byteLength,
        item.sha256Hex,
        item.sha256B64u,
        item.upload.upload_id,
      );
      if (item.upload.r2_key !== finalKey) {
        await this.env.ARTIFACTS.delete(item.upload.r2_key).catch(() => {});
      }
    }

    return { ok: true, file_uploads: fileMap };
  }

  private getUploadRecord(uploadId: string): UploadRecord | null {
    const row = this.ctx.storage.sql
      .exec<{
        upload_id: string;
        r2_key: string;
        filename: string;
        mime_type: string;
        expected_size: number | null;
        actual_size: number | null;
        sha256_hex: string | null;
        sha256_b64url: string | null;
        confirmed: number;
        consumed: number;
        ephemeral: number;
        cleaned: number;
        created_at: string;
        expires_at: string;
      }>("SELECT * FROM uploads WHERE upload_id = ?", uploadId)
      .toArray()[0];
    if (!row) return null;
    return {
      upload_id: row.upload_id,
      r2_key: row.r2_key,
      filename: row.filename,
      mime_type: row.mime_type,
      expected_size: row.expected_size,
      actual_size: row.actual_size,
      sha256_hex: row.sha256_hex,
      sha256_b64url: row.sha256_b64url,
      confirmed: row.confirmed === 1,
      consumed: row.consumed === 1,
      ephemeral: row.ephemeral === 1,
      cleaned: row.cleaned === 1,
      created_at: row.created_at,
      expires_at: row.expires_at,
    };
  }

  // --- Jobs / SEP-2663 Tasks Engine ---

  private async submitJob(input: SubmitJobInput): Promise<JobRecord> {
    if (!Array.isArray(input.command) || input.command.length === 0) {
      throw new Error("command must be a non-empty array of strings");
    }

    // If an input_upload_id was given (plain tools flow), confirm it exists in R2 before creating the job.
    let inputUpload: UploadRecord | null = null;
    if (input.input_upload_id) {
      inputUpload = this.getUploadRecord(input.input_upload_id);
      if (!inputUpload || inputUpload.cleaned) {
        throw new Error(`input_artifact_id "${input.input_upload_id}" not found or already cleaned`);
      }
      if (!this.env.ARTIFACTS) {
        throw new Error("R2 ARTIFACTS bucket not configured");
      }
      const head = await this.env.ARTIFACTS.head(inputUpload.r2_key);
      if (!head) {
        throw new Error(`bytes for input_artifact_id "${input.input_upload_id}" have not been uploaded yet`);
      }
      if (!inputUpload.confirmed) {
        this.ctx.storage.sql.exec(
          "UPDATE uploads SET confirmed = 1, actual_size = ? WHERE upload_id = ?",
          head.size,
          inputUpload.upload_id,
        );
        inputUpload.confirmed = true;
        inputUpload.actual_size = head.size;
      }
    }

    const jobId = `job_${crypto.randomUUID().replace(/-/g, "").slice(0, 20)}`;
    const workspaceId = safeWorkspaceId(input.workspace_id);
    const nowIso = new Date().toISOString();
    const deleteAfterJob = input.delete_after_job ?? true;

    // Durably persist job BEFORE returning (SEP-2663 durability requirement).
    this.ctx.storage.sql.exec(
      `INSERT INTO jobs (
        job_id, status, status_message, workspace_id, routed_to, command_json,
        artifacts_json, input_upload_id, delete_after_job, log_tail, log_bytes,
        created_at, updated_at, ttl_ms, poll_interval_ms
      ) VALUES (?, 'working', 'Routing job to build mesh...', ?, NULL, ?, '[]', ?, ?, '', 0, ?, ?, ?, ?)`,
      jobId,
      workspaceId,
      JSON.stringify(input.command),
      inputUpload?.upload_id ?? null,
      deleteAfterJob ? 1 : 0,
      nowIso,
      nowIso,
      DEFAULT_JOB_TTL_MS,
      DEFAULT_POLL_INTERVAL_MS,
    );

    const runPromise = this.executeJob(jobId, workspaceId, input, inputUpload, deleteAfterJob);
    this.ctx.waitUntil(runPromise);

    const waitMs = Math.max(0, Math.min(input.wait_ms ?? 0, 25_000));
    if (waitMs > 0 && this.getJobRecord(jobId)?.status === "working") {
      let waiterFn: ((job: JobRecord) => void) | null = null;
      let waitTimer: ReturnType<typeof setTimeout> | null = null;
      try {
        await Promise.race([
          new Promise<void>((resolve) => {
            waiterFn = () => resolve();
            const list = this.completionWaiters.get(jobId) ?? [];
            list.push(waiterFn);
            this.completionWaiters.set(jobId, list);
          }),
          new Promise<void>((resolve) => {
            waitTimer = setTimeout(resolve, waitMs);
          }),
        ]);
      } finally {
        if (waitTimer) clearTimeout(waitTimer);
        if (waiterFn) {
          const list = this.completionWaiters.get(jobId);
          if (list) {
            const idx = list.indexOf(waiterFn);
            if (idx >= 0) list.splice(idx, 1);
            if (list.length === 0) this.completionWaiters.delete(jobId);
          }
        }
      }
    }

    return this.getJobRecord(jobId)!;
  }

  private async executeJob(
    jobId: string,
    workspaceId: string,
    input: SubmitJobInput,
    inputUpload: UploadRecord | null,
    deleteAfterJob: boolean,
  ): Promise<void> {
    let ws: WebSocket | null = null;
    let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
    let maxJobTimeoutSecs = DEFAULT_CLUSTER_CONFIG.maxJobTimeoutSecs;
    let timedOut = false;
    const isCancelled = () =>
      this.cancelledJobs.has(jobId) || this.getJobRecord(jobId)?.status !== "working";
    try {
      const clusterConfig = await getClusterConfig(this.env.KEYSTONE).catch(
        () => DEFAULT_CLUSTER_CONFIG,
      );
      maxJobTimeoutSecs = clusterConfig.maxJobTimeoutSecs;
      if (isCancelled()) return;
      const headers = new Headers();
      headers.set("Upgrade", "websocket");
      headers.set("X-Cloudbuild-Workspace", workspaceId);
      if (input.os) headers.set("X-Cloudbuild-OS", input.os);
      if (input.arch) headers.set("X-Cloudbuild-Arch", input.arch);
      if (input.gpu) headers.set("X-Cloudbuild-GPU", "true");
      if (input.require_tags && input.require_tags.length > 0) {
        headers.set("X-Cloudbuild-Require", input.require_tags.join(","));
      }
      if (input.min_versions && Object.keys(input.min_versions).length > 0) {
        const joined = Object.entries(input.min_versions)
          .map(([k, v]) => `${k}=${v}`)
          .join(",");
        headers.set("X-Cloudbuild-Min-Versions", joined);
      }
      if (input.probes && input.probes.length > 0) {
        headers.set("X-Cloudbuild-Probes", encodeProbesHeader(input.probes));
      }
      if (input.node) headers.set("X-Cloudbuild-Node", input.node);
      if (input.min_memory_mb) headers.set("X-Cloudbuild-Min-Ram-Mb", String(input.min_memory_mb));
      if (input.fallback) headers.set("X-Cloudbuild-Fallback", input.fallback);
      headers.set("X-Cloudbuild-Image", input.image ?? clusterConfig.defaultCloudImage);

      const wsReq = new Request("https://mesh/ws", { method: "GET", headers });
      const targetResp = this.env.MESH_HUB
        ? await this.env.MESH_HUB.getByName("global").fetch(wsReq)
        : await this.env.BUILD_BOX.getByName(workspaceId).fetch(wsReq);

      if (targetResp.status !== 101 || !targetResp.webSocket) {
        const errHeader = targetResp.headers.get("X-Cloudbuild-Error");
        const bodyText = await targetResp.text().catch(() => "");
        const reason = errHeader || bodyText || `routing failed (HTTP ${targetResp.status})`;
        await this.finishJob(jobId, {
          status: "failed",
          statusMessage: reason,
          error: { code: -32004, message: reason },
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
        return;
      }

      const routedTo = targetResp.headers.get("X-Cloudbuild-Routed-To") ?? "container:rust-stable";
      ws = targetResp.webSocket;
      ws.accept();

      // If cancelJob arrived while awaiting routing, close the socket immediately without running.
      if (isCancelled()) return;

      const activeRun: ActiveRun = { ws, buildId: null, cancelled: false, timedOut: false };
      this.activeRuns.set(jobId, activeRun);
      this.updateJobStatus(jobId, "working", `Connected to ${routedTo}; preparing workspace...`, routedTo);

      const rpc = new WorkerRpcClient(ws, (method, params) => {
        if (method === "exec.output") {
          const p = params as { build_id?: string; stream?: string; text?: string };
          if (p.build_id && !activeRun.buildId) activeRun.buildId = p.build_id;
          if (typeof p.text === "string" && p.text.length > 0) {
            this.appendLogChunk(jobId, p.stream === "stderr" ? "stderr" : "stdout", p.text);
          }
        } else if (method === "exec.state") {
          const p = params as { build_id?: string; phase?: string };
          if (p.build_id && !activeRun.buildId) activeRun.buildId = p.build_id;
        }
      });

      const hostInfo = (await rpc.call("host.info", {})) as { os?: string };
      const remoteOs = hostInfo.os ?? input.os ?? "linux";

      // Stage inline files, CAS sha256 blobs, and/or R2 input archive via native BLAKE3 CAS sync.
      const stagedFiles = new Map<string, { bytes: Uint8Array; mode: number }>();
      if (input.files) {
        const te = new TextEncoder();
        for (const [relPath, content] of Object.entries(input.files)) {
          stagedFiles.set(relPath, { bytes: te.encode(content), mode: 0o644 });
        }
      }

      if (input.cas_inputs && input.cas_inputs.length > 0) {
        if (!this.env.ARTIFACTS) {
          throw new Error("R2 ARTIFACTS bucket not configured for cas_inputs");
        }
        for (const ref of input.cas_inputs) {
          const hex = ref.sha256.trim().toLowerCase();
          if (!/^[a-f0-9]{64}$/.test(hex)) {
            throw new Error(`invalid sha256 "${ref.sha256}" in cas_inputs for "${ref.path}"`);
          }
          const obj = await this.env.ARTIFACTS.get(`cas/${hex}`);
          if (!obj) {
            throw new Error(`CAS blob ${hex} (${ref.path}) not found in R2`);
          }
          const bytes = new Uint8Array(await obj.arrayBuffer());
          stagedFiles.set(ref.path, { bytes, mode: ref.executable ? 0o755 : 0o644 });
        }
      }

      let archiveRelName: string | null = null;
      if (inputUpload && this.env.ARTIFACTS) {
        const obj = await this.env.ARTIFACTS.get(inputUpload.r2_key);
        if (!obj) {
          throw new Error(`staged input blob ${inputUpload.upload_id} missing from R2`);
        }
        const bytes = new Uint8Array(await obj.arrayBuffer());
        const ext = archiveExtension(inputUpload.filename, inputUpload.mime_type);
        archiveRelName = `_cloudbuild_input${ext}`;
        stagedFiles.set(archiveRelName, { bytes, mode: 0o644 });
      }

      if (stagedFiles.size > 0) {
        this.updateJobStatus(jobId, "working", `Syncing ${stagedFiles.size} input file(s) to ${routedTo}...`, routedTo);
        await this.syncFilesOverRpc(rpc, workspaceId, stagedFiles);
      }

      // Extract uploaded archive cleanly inside workspace on the target node.
      if (archiveRelName) {
        this.updateJobStatus(jobId, "working", `Extracting input archive on ${routedTo}...`, routedTo);
        const extractCmd =
          remoteOs === "windows"
            ? ["cmd", "/C", `tar -xf ${archiveRelName} && del /F /Q ${archiveRelName}`]
            : archiveRelName.endsWith(".zip")
              ? ["sh", "-c", `unzip -o -q ${archiveRelName} && rm -f ${archiveRelName}`]
              : ["sh", "-c", `tar -xf ${archiveRelName} && rm -f ${archiveRelName}`];
        const extractRes = (await rpc.call("exec.run", {
          workspace_id: workspaceId,
          program: extractCmd[0],
          args: extractCmd.slice(1),
          env: {},
          color: "never",
          fetch_artifacts: false,
          artifact_dirs: [],
        })) as { exit_code: number };
        if (extractRes.exit_code !== 0) {
          throw new Error(`failed to extract input archive (exit ${extractRes.exit_code})`);
        }
      }

      // Optional git clone/fetch step.
      if (input.git?.url) {
        this.updateJobStatus(jobId, "working", `Cloning ${input.git.url} on ${routedTo}...`, routedTo);
        const gitUrl = input.git.url;
        const gitRef = input.git.ref;
        const gitCmd =
          remoteOs === "windows"
            ? [
                "cmd",
                "/C",
                gitRef
                  ? `if not exist .git (git clone --depth 1 "${gitUrl}" .) && git fetch --depth 1 origin "${gitRef}" && git checkout FETCH_HEAD`
                  : `if not exist .git (git clone --depth 1 "${gitUrl}" .) else (git pull --ff-only)`,
              ]
            : [
                "sh",
                "-c",
                gitRef
                  ? `if [ ! -d .git ]; then git clone --depth 1 ${shellEscapePosix(gitUrl)} .; fi && git fetch --depth 1 origin ${shellEscapePosix(gitRef)} && git checkout FETCH_HEAD`
                  : `if [ ! -d .git ]; then git clone --depth 1 ${shellEscapePosix(gitUrl)} .; else git pull --ff-only; fi`,
              ];
        const gitRes = (await rpc.call("exec.run", {
          workspace_id: workspaceId,
          program: gitCmd[0],
          args: gitCmd.slice(1),
          env: {},
          color: "never",
          fetch_artifacts: false,
          artifact_dirs: [],
        })) as { exit_code: number };
        if (gitRes.exit_code !== 0) {
          throw new Error(`git checkout failed (exit ${gitRes.exit_code})`);
        }
      }

      if (activeRun.cancelled) {
        await this.finishJob(jobId, {
          status: "cancelled",
          statusMessage: "Cancelled before execution",
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
        return;
      }

      // Enforce live ClusterConfig maxJobTimeoutSecs watchdog.
      const timeoutMs = Math.max(30, clusterConfig.maxJobTimeoutSecs) * 1000;
      timeoutHandle = setTimeout(() => {
        timedOut = true;
        activeRun.timedOut = true;
        activeRun.cancelled = true;
        if (activeRun.buildId) {
          rpc.call("exec.cancel", { build_id: activeRun.buildId }).catch(() => {});
        }
        try {
          ws?.close(1000, "job timeout exceeded");
        } catch {
          // ignore
        }
      }, timeoutMs);

      // Execute the user's command!
      this.updateJobStatus(
        jobId,
        "working",
        `Running \`${input.command.join(" ")}\` on ${routedTo}...`,
        routedTo,
      );
      const artifactDirs = input.artifact_dirs ?? [];
      const execRes = (await rpc.call("exec.run", {
        workspace_id: workspaceId,
        program: input.command[0]!,
        args: input.command.slice(1),
        env: input.env ?? {},
        color: "never",
        ...(input.cwd ? { cwd_rel: input.cwd } : {}),
        fetch_artifacts: artifactDirs.length > 0,
        artifact_dirs: artifactDirs,
      })) as {
        build_id: string;
        exit_code: number;
        duration_ms: number;
        artifacts?: Array<{ path: string; len: number }>;
      };

      if (timeoutHandle) {
        clearTimeout(timeoutHandle);
        timeoutHandle = null;
      }

      if (activeRun.cancelled) {
        await this.finishJob(jobId, {
          status: timedOut ? "failed" : "cancelled",
          statusMessage: timedOut
            ? `Job exceeded maxJobTimeoutSecs (${clusterConfig.maxJobTimeoutSecs}s)`
            : "Cancelled by client",
          ...(timedOut
            ? {
                error: {
                  code: -32008,
                  message: `Job exceeded maxJobTimeoutSecs (${clusterConfig.maxJobTimeoutSecs}s)`,
                },
              }
            : {}),
          exitCode: execRes.exit_code,
          durationMs: execRes.duration_ms,
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
        return;
      }

      // Pull requested artifacts from the node and store them deduplicated in R2 `cas/{sha256}`.
      const storedArtifacts: JobArtifactRecord[] = [];
      if (this.env.ARTIFACTS && Array.isArray(execRes.artifacts) && execRes.artifacts.length > 0) {
        this.updateJobStatus(
          jobId,
          "working",
          `Collecting ${execRes.artifacts.length} artifact(s) to R2 CAS...`,
          routedTo,
        );
        let nextStreamId = 1000;
        for (const art of execRes.artifacts.slice(0, 64)) {
          const streamId = nextStreamId++;
          const artBytes = await rpc.fetchArtifact(workspaceId, art.path, streamId);
          const digestHex = await sha256Hex(artBytes);
          const digestB64u = await sha256Base64Url(artBytes);
          const r2Key = `cas/${digestHex}`;
          const name = art.path.split("/").pop() || "artifact";
          const mimeType = guessMimeType(name);
          await this.env.ARTIFACTS.put(r2Key, artBytes, {
            httpMetadata: { contentType: mimeType },
            customMetadata: { path: art.path, sha256: digestHex, job_id: jobId },
          });
          storedArtifacts.push({
            path: art.path,
            name,
            r2_key: r2Key,
            sha256: digestHex,
            sha256_b64url: digestB64u,
            size: artBytes.byteLength,
            mime_type: mimeType,
          });
        }
      }

      // Per SEP-2663: even non-zero exit codes reach `completed` (with isError: true in CallToolResult).
      await this.finishJob(jobId, {
        status: "completed",
        statusMessage:
          execRes.exit_code === 0
            ? `Completed on ${routedTo} in ${(execRes.duration_ms / 1000).toFixed(2)}s`
            : `Exited with status ${execRes.exit_code} on ${routedTo}`,
        exitCode: execRes.exit_code,
        durationMs: execRes.duration_ms,
        artifacts: storedArtifacts,
        inputUpload,
        deleteAfterJob,
        callbackUrl: input.callback_url,
        callbackHeaders: input.callback_headers,
      });
    } catch (err) {
      const activeRun = this.activeRuns.get(jobId);
      const msg = err instanceof Error ? err.message : String(err);
      if (timedOut || activeRun?.timedOut) {
        const timeoutMsg = `Job exceeded maxJobTimeoutSecs (${maxJobTimeoutSecs}s)`;
        await this.finishJob(jobId, {
          status: "failed",
          statusMessage: timeoutMsg,
          error: { code: -32008, message: timeoutMsg },
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
      } else if (activeRun?.cancelled || this.cancelledJobs.has(jobId)) {
        await this.finishJob(jobId, {
          status: "cancelled",
          statusMessage: "Cancelled by client",
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
      } else {
        await this.finishJob(jobId, {
          status: "failed",
          statusMessage: msg,
          error: { code: -32603, message: msg },
          inputUpload,
          deleteAfterJob,
          callbackUrl: input.callback_url,
          callbackHeaders: input.callback_headers,
        });
      }
    } finally {
      if (timeoutHandle) {
        clearTimeout(timeoutHandle);
        timeoutHandle = null;
      }
      this.activeRuns.delete(jobId);
      this.cancelledJobs.delete(jobId);
      if (ws) {
        try {
          ws.close(1000, "job finished");
        } catch {
          // ignore
        }
      }
    }
  }

  private async syncFilesOverRpc(
    rpc: WorkerRpcClient,
    workspaceId: string,
    files: Map<string, { bytes: Uint8Array; mode: number }>,
  ): Promise<void> {
    const entries: Array<{
      path: string;
      kind: "file";
      hash: string;
      len: number;
      mode: number;
    }> = [];
    const byHash = new Map<string, Uint8Array>();

    for (const [relPath, item] of files.entries()) {
      const hash = blake3Hex(item.bytes);
      byHash.set(hash, item.bytes);
      entries.push({
        path: relPath,
        kind: "file",
        hash,
        len: item.bytes.byteLength,
        mode: item.mode,
      });
    }
    entries.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));

    const manifest = { entries };
    const diff = (await rpc.call("workspace.diff", {
      workspace_id: workspaceId,
      manifest,
    })) as { missing_blobs: string[] };

    let streamId = 1;
    for (const hash of diff.missing_blobs) {
      const bytes = byHash.get(hash);
      if (!bytes) continue;
      const sid = streamId++;
      const putPromise = rpc.call("blob.put", {
        hash,
        len: bytes.byteLength,
        stream_id: sid,
      });
      for (let off = 0; off < bytes.byteLength; off += CHUNK_SIZE) {
        const chunk = bytes.subarray(off, Math.min(off + CHUNK_SIZE, bytes.byteLength));
        rpc.sendBinary(encodeBinaryFrame(FRAME_KIND_BLOB, sid, chunk));
      }
      await putPromise;
    }

    await rpc.call("workspace.apply", {
      workspace_id: workspaceId,
      manifest,
      preserve_dirs: ["target", "node_modules"],
    });
  }

  private appendLogChunk(jobId: string, stream: "stdout" | "stderr", text: string): void {
    const nowIso = new Date().toISOString();
    const row = this.ctx.storage.sql
      .exec<{ log_tail: string; log_bytes: number }>(
        "SELECT log_tail, log_bytes FROM jobs WHERE job_id = ?",
        jobId,
      )
      .toArray()[0];
    if (!row) return;

    const chunkBytes = new TextEncoder().encode(text).byteLength;
    const newTotal = row.log_bytes + chunkBytes;
    const combined = row.log_tail + text;
    const newTail =
      combined.length > MAX_INLINE_LOG_TAIL
        ? combined.slice(combined.length - MAX_INLINE_LOG_TAIL)
        : combined;
    const lastLine = text
      .trim()
      .split(/\r?\n/)
      .filter((l) => l.trim().length > 0)
      .pop();

    this.ctx.storage.sql.exec(
      "INSERT INTO job_log_chunks (job_id, stream, text, byte_offset, created_at) VALUES (?, ?, ?, ?, ?)",
      jobId,
      stream,
      text,
      row.log_bytes,
      nowIso,
    );
    this.ctx.storage.sql.exec(
      "UPDATE jobs SET log_tail = ?, log_bytes = ?, status_message = ?, updated_at = ? WHERE job_id = ? AND status = 'working'",
      newTail,
      newTotal,
      lastLine ? lastLine.slice(0, 140) : "Running...",
      nowIso,
      jobId,
    );
  }

  private updateJobStatus(
    jobId: string,
    status: JobStatus,
    statusMessage: string,
    routedTo: string | null,
  ): void {
    this.ctx.storage.sql.exec(
      "UPDATE jobs SET status = ?, status_message = ?, routed_to = COALESCE(?, routed_to), updated_at = ? WHERE job_id = ? AND status = 'working'",
      status,
      statusMessage,
      routedTo,
      new Date().toISOString(),
      jobId,
    );
  }

  private async finishJob(
    jobId: string,
    opts: {
      status: "completed" | "failed" | "cancelled";
      statusMessage: string;
      exitCode?: number;
      durationMs?: number;
      error?: { code: number; message: string };
      artifacts?: JobArtifactRecord[];
      inputUpload: UploadRecord | null;
      deleteAfterJob: boolean;
      callbackUrl?: string | undefined;
      callbackHeaders?: Record<string, string> | undefined;
    },
  ): Promise<void> {
    const nowIso = new Date().toISOString();
    // Terminal-state immutability: atomically claim the single transition out of `working`
    // BEFORE persisting logs or firing webhooks so concurrent finish/cancel never fires twice.
    const claim = this.ctx.storage.sql.exec(
      `UPDATE jobs
       SET status = ?, status_message = ?, exit_code = ?, duration_ms = ?,
           error_json = ?, artifacts_json = ?, updated_at = ?
       WHERE job_id = ? AND status = 'working'`,
      opts.status,
      opts.statusMessage,
      opts.exitCode ?? null,
      opts.durationMs ?? null,
      opts.error ? JSON.stringify(opts.error) : null,
      JSON.stringify(opts.artifacts ?? []),
      nowIso,
      jobId,
    );
    if (claim.rowsWritten !== 1) {
      return;
    }

    // Persist full log to R2 (`logs/{job_id}.log`) if bucket is bound.
    let logR2Key: string | null = null;
    if (this.env.ARTIFACTS) {
      const chunks = this.ctx.storage.sql
        .exec<{ text: string }>(
          "SELECT text FROM job_log_chunks WHERE job_id = ? ORDER BY id ASC",
          jobId,
        )
        .toArray();
      const fullLog = chunks.map((c) => c.text).join("");
      if (fullLog.length > 0) {
        logR2Key = `logs/${jobId}.log`;
        await this.env.ARTIFACTS.put(logR2Key, fullLog, {
          httpMetadata: { contentType: "text/plain; charset=utf-8" },
        }).catch(() => {
          logR2Key = null;
        });
        if (logR2Key) {
          this.ctx.storage.sql.exec(
            "UPDATE jobs SET log_r2_key = ? WHERE job_id = ?",
            logR2Key,
            jobId,
          );
        }
      }

      // Ephemeral input cleanup invariant (`ephemeral_cleaned_after_terminal` in Spock!).
      if (opts.deleteAfterJob && opts.inputUpload && opts.inputUpload.ephemeral) {
        await this.env.ARTIFACTS.delete(opts.inputUpload.r2_key).catch(() => {});
        this.ctx.storage.sql.exec(
          "UPDATE uploads SET cleaned = 1 WHERE upload_id = ?",
          opts.inputUpload.upload_id,
        );
      }
    }

    const finalJob = this.getJobRecord(jobId);
    const waiters = this.completionWaiters.get(jobId);
    if (waiters && finalJob) {
      this.completionWaiters.delete(jobId);
      for (const fn of waiters) fn(finalJob);
    }

    if (finalJob && opts.callbackUrl && /^https?:\/\//i.test(opts.callbackUrl)) {
      const callbackUrl = opts.callbackUrl;
      const extraHeaders = opts.callbackHeaders ?? {};
      this.ctx.waitUntil(
        deliverJobCallback(callbackUrl, extraHeaders, finalJob).catch((err) =>
          console.warn("job callback delivery failed", { jobId, err }),
        ),
      );
    }
  }

  private async cancelJob(jobId: string): Promise<boolean> {
    const job = this.getJobRecord(jobId);
    if (!job) return false;
    if (job.status !== "working") return true;

    this.cancelledJobs.add(jobId);
    const run = this.activeRuns.get(jobId);
    if (run) {
      run.cancelled = true;
      if (run.buildId) {
        try {
          run.ws.send(
            JSON.stringify({
              jsonrpc: "2.0",
              id: 999999,
              method: "exec.cancel",
              params: { build_id: run.buildId },
            }),
          );
        } catch {
          // ignore
        }
      }
      try {
        run.ws.close(1000, "cancelled");
      } catch {
        // ignore
      }
    } else {
      await this.finishJob(jobId, {
        status: "cancelled",
        statusMessage: "Cancelled by client",
        inputUpload: job.input_upload_id ? this.getUploadRecord(job.input_upload_id) : null,
        deleteAfterJob: job.delete_after_job,
      });
    }
    return true;
  }

  private getJobRecord(jobId: string): JobRecord | null {
    const row = this.ctx.storage.sql
      .exec<{
        job_id: string;
        status: JobStatus;
        status_message: string;
        workspace_id: string;
        routed_to: string | null;
        command_json: string;
        exit_code: number | null;
        duration_ms: number | null;
        error_json: string | null;
        artifacts_json: string;
        input_upload_id: string | null;
        delete_after_job: number;
        log_r2_key: string | null;
        log_tail: string;
        log_bytes: number;
        created_at: string;
        updated_at: string;
        ttl_ms: number;
        poll_interval_ms: number;
      }>("SELECT * FROM jobs WHERE job_id = ?", jobId)
      .toArray()[0];
    if (!row) return null;
    return {
      job_id: row.job_id,
      status: row.status,
      status_message: row.status_message,
      workspace_id: row.workspace_id,
      routed_to: row.routed_to,
      command: JSON.parse(row.command_json) as string[],
      exit_code: row.exit_code,
      duration_ms: row.duration_ms,
      error: row.error_json ? (JSON.parse(row.error_json) as { code: number; message: string }) : null,
      artifacts: JSON.parse(row.artifacts_json) as JobArtifactRecord[],
      input_upload_id: row.input_upload_id,
      delete_after_job: row.delete_after_job === 1,
      log_r2_key: row.log_r2_key,
      log_tail: row.log_tail,
      log_bytes: row.log_bytes,
      created_at: row.created_at,
      updated_at: row.updated_at,
      ttl_ms: row.ttl_ms,
      poll_interval_ms: row.poll_interval_ms,
    };
  }

  private listJobs(limit: number): JobRecord[] {
    const rows = this.ctx.storage.sql
      .exec<{ job_id: string }>(
        "SELECT job_id FROM jobs ORDER BY created_at DESC LIMIT ?",
        limit,
      )
      .toArray();
    return rows
      .map((r) => this.getJobRecord(r.job_id))
      .filter((j): j is JobRecord => j !== null);
  }

  private async getJobLogs(
    jobId: string,
    offset: number,
    limit: number,
  ): Promise<{
    job_id: string;
    status: JobStatus;
    offset: number;
    next_offset: number;
    total_bytes: number;
    eof: boolean;
    output: string;
    chunks: Array<{ stream: string; text: string; offset: number }>;
  }> {
    const job = this.getJobRecord(jobId);
    if (!job) {
      throw new Error(`job "${jobId}" not found`);
    }
    const safeOffset = Math.max(0, Math.floor(offset));
    const safeLimit = Math.max(1024, Math.min(Math.floor(limit), 256 * 1024));

    const rows = this.ctx.storage.sql
      .exec<{ stream: string; text: string; byte_offset: number }>(
        "SELECT stream, text, byte_offset FROM job_log_chunks WHERE job_id = ? AND byte_offset >= ? ORDER BY id ASC",
        jobId,
        safeOffset,
      )
      .toArray();

    const chunks: Array<{ stream: string; text: string; offset: number }> = [];
    let out = "";
    let nextOffset = safeOffset;
    const te = new TextEncoder();
    for (const r of rows) {
      const len = te.encode(r.text).byteLength;
      if (out.length > 0 && out.length + r.text.length > safeLimit) break;
      chunks.push({ stream: r.stream, text: r.text, offset: r.byte_offset });
      out += r.text;
      nextOffset = r.byte_offset + len;
    }

    return {
      job_id: jobId,
      status: job.status,
      offset: safeOffset,
      next_offset: nextOffset,
      total_bytes: job.log_bytes,
      eof: job.status !== "working" && nextOffset >= job.log_bytes,
      output: out,
      chunks,
    };
  }
}

/** Minimal CloudBuild JSON-RPC 2.0 + binary frame client over a DO WebSocket. */
class WorkerRpcClient {
  private nextId = 1;
  private readonly pending = new Map<
    number,
    { resolve: (v: unknown) => void; reject: (e: Error) => void }
  >();
  private readonly artifactStreams = new Map<number, Uint8Array[]>();
  private readonly pendingBinaryReads: Promise<void>[] = [];
  private binaryDebugLog: string[] = [];

  constructor(
    private readonly ws: WebSocket,
    private readonly onNotification: (method: string, params: unknown) => void,
  ) {
    ws.addEventListener("message", (ev) => {
      if (typeof ev.data === "string") {
        let msg: {
          id?: number;
          method?: string;
          params?: unknown;
          result?: unknown;
          error?: { code?: number; message?: string };
        };
        try {
          msg = JSON.parse(ev.data) as typeof msg;
        } catch {
          return;
        }
        if (typeof msg.method === "string" && msg.id === undefined) {
          this.onNotification(msg.method, msg.params);
          return;
        }
        if (typeof msg.id === "number") {
          const slot = this.pending.get(msg.id);
          if (!slot) return;
          this.pending.delete(msg.id);
          if (msg.error) {
            slot.reject(new Error(msg.error.message || `RPC error ${msg.error.code ?? -1}`));
          } else {
            slot.resolve(msg.result);
          }
        }
        return;
      }

      const raw = ev.data as unknown;
      const handleBytes = (bytes: Uint8Array) => {
        const frame = decodeBinaryFrame(bytes);
        if (this.binaryDebugLog.length < 8) {
          this.binaryDebugLog.push(
            `len=${bytes.byteLength},hdr=${bytes[0]}/${bytes[1]},sid=${frame?.streamId ?? "null"},pay=${frame?.payload.byteLength ?? 0}`,
          );
        }
        if (frame && frame.kind === FRAME_KIND_ARTIFACT) {
          const list = this.artifactStreams.get(frame.streamId);
          if (list) list.push(new Uint8Array(frame.payload));
        }
      };

      if (raw instanceof ArrayBuffer) {
        handleBytes(new Uint8Array(raw));
      } else if (ArrayBuffer.isView(raw)) {
        handleBytes(new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength));
      } else if (typeof raw === "object" && raw !== null && "byteLength" in raw) {
        handleBytes(new Uint8Array(raw as ArrayBuffer));
      } else if (
        typeof raw === "object" &&
        raw !== null &&
        "arrayBuffer" in raw &&
        typeof (raw as Blob).arrayBuffer === "function"
      ) {
        const p = (raw as Blob).arrayBuffer().then((buf) => handleBytes(new Uint8Array(buf)));
        this.pendingBinaryReads.push(p);
      } else if (this.binaryDebugLog.length < 8) {
        this.binaryDebugLog.push(`unknown:${typeof raw}:${Object.prototype.toString.call(raw)}`);
      }
    });

    ws.addEventListener("close", () => {
      for (const [, slot] of this.pending) {
        slot.reject(new Error("remote build websocket closed unexpectedly"));
      }
      this.pending.clear();
    });

    ws.addEventListener("error", () => {
      for (const [, slot] of this.pending) {
        slot.reject(new Error("remote build websocket error"));
      }
      this.pending.clear();
    });
  }

  call(method: string, params: unknown): Promise<unknown> {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      try {
        this.ws.send(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
      } catch (err) {
        this.pending.delete(id);
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  sendBinary(buf: ArrayBuffer): void {
    this.ws.send(buf);
  }

  async fetchArtifact(workspaceId: string, relPath: string, streamId: number): Promise<Uint8Array> {
    this.artifactStreams.set(streamId, []);
    try {
      const res = (await this.call("artifact.get", {
        workspace_id: workspaceId,
        path: relPath,
        stream_id: streamId,
      })) as { len?: number };
      if (this.pendingBinaryReads.length > 0) {
        await Promise.all(this.pendingBinaryReads.splice(0));
      }
      const chunks = this.artifactStreams.get(streamId) ?? [];
      let total = 0;
      for (const c of chunks) total += c.byteLength;
      if (typeof res?.len === "number" && res.len !== total) {
        throw new Error(
          `artifact "${relPath}" short read: expected ${res.len} bytes, got ${total} bytes (stream=${streamId}, dbg=${this.binaryDebugLog.join(";") || "none"})`,
        );
      }
      const merged = new Uint8Array(total);
      let off = 0;
      for (const c of chunks) {
        merged.set(c, off);
        off += c.byteLength;
      }
      return merged;
    } finally {
      this.artifactStreams.delete(streamId);
    }
  }
}

async function deliverJobCallback(
  url: string,
  extraHeaders: Record<string, string>,
  job: JobRecord,
): Promise<void> {
  const payload = JSON.stringify({
    job_id: job.job_id,
    status: job.status,
    status_message: job.status_message,
    routed_to: job.routed_to,
    exit_code: job.exit_code,
    duration_ms: job.duration_ms,
    error: job.error,
    artifacts: job.artifacts,
    log_tail: job.log_tail,
    log_bytes: job.log_bytes,
    updated_at: job.updated_at,
  });
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const resp = await fetch(url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "user-agent": "cloudbuild-jobhub/1",
          ...extraHeaders,
        },
        body: payload,
        signal: AbortSignal.timeout(10_000),
      });
      if (resp.ok || resp.status < 500) return;
    } catch {
      // retry once on transient error
    }
    if (attempt === 0) {
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}
