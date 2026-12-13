import type { WorkerEnv } from "./build-box.ts";
import type { CapabilityProbe } from "./mesh-router.ts";

const SHA256_RE = /^[a-f0-9]{64}$/;
const encoder = new TextEncoder();

export const MAX_INLINE_BYTES = 1024 * 1024; // 1 MiB (SEP-3635 maxInlineBytes)
export const MAX_UPLOAD_BYTES = 512 * 1024 * 1024; // 512 MiB

export type JobStatus = "working" | "completed" | "failed" | "cancelled";

export interface JobArtifactRecord {
  path: string;
  name: string;
  r2_key: string;
  sha256: string;
  sha256_b64url: string;
  size: number;
  mime_type: string;
}

export interface JobRecord {
  job_id: string;
  status: JobStatus;
  status_message: string;
  workspace_id: string;
  routed_to: string | null;
  command: string[];
  exit_code: number | null;
  duration_ms: number | null;
  error: { code: number; message: string } | null;
  artifacts: JobArtifactRecord[];
  input_upload_id: string | null;
  delete_after_job: boolean;
  log_r2_key: string | null;
  log_tail: string;
  log_bytes: number;
  created_at: string;
  updated_at: string;
  ttl_ms: number;
  poll_interval_ms: number;
}

export interface CasInputRef {
  path: string;
  sha256: string;
  executable?: boolean;
}

export interface SubmitJobInput {
  command: string[];
  workspace_id?: string;
  os?: "linux" | "macos" | "windows";
  arch?: "x86_64" | "aarch64";
  gpu?: boolean;
  require_tags?: string[];
  min_versions?: Record<string, string>;
  probes?: CapabilityProbe[];
  node?: string;
  min_memory_mb?: number;
  fallback?: "container" | "none";
  image?: string;
  env?: Record<string, string>;
  cwd?: string;
  files?: Record<string, string>;
  cas_inputs?: CasInputRef[];
  git?: { url: string; ref?: string };
  input_upload_id?: string;
  artifact_dirs?: string[];
  delete_after_job?: boolean;
  wait_ms?: number;
  callback_url?: string;
  callback_headers?: Record<string, string>;
}

/** Attach signed download targets to a job's artifacts for MCP/REST responses. */
export async function hydrateJobArtifacts(
  env: WorkerEnv,
  origin: string,
  artifacts: JobArtifactRecord[],
): Promise<{
  artifacts: Array<JobArtifactRecord & { download_url: string; expires_at: string }>;
  mcpDownloads: Array<{
    name: string;
    mimeType: string;
    size: number;
    digest?: { algorithm: "sha-256"; value: string };
    url?: string;
    path?: string;
    credentials: "omit" | "include";
    expiresAt: string;
  }>;
}> {
  const hydrated = [];
  const mcpDownloads = [];
  for (const a of artifacts) {
    const target = await mintDownloadTarget(env, origin, {
      key: a.r2_key,
      filename: a.name,
      mimeType: a.mime_type,
      size: a.size,
      sha256Base64Url: a.sha256_b64url,
    });
    hydrated.push({
      ...a,
      download_url: target.directUrl,
      expires_at: target.expiresAt,
    });
    const { directUrl: _unused, ...mcpTarget } = target;
    mcpDownloads.push(mcpTarget);
  }
  return { artifacts: hydrated, mcpDownloads };
}

export interface R2PresignConfig {
  accountId: string;
  accessKeyId: string;
  secretAccessKey: string;
  bucketName: string;
}

export function getR2PresignConfig(env: WorkerEnv): R2PresignConfig | null {
  if (
    env.R2_ACCOUNT_ID &&
    env.R2_ACCESS_KEY_ID &&
    env.R2_SECRET_ACCESS_KEY &&
    env.R2_BUCKET_NAME
  ) {
    return {
      accountId: env.R2_ACCOUNT_ID,
      accessKeyId: env.R2_ACCESS_KEY_ID,
      secretAccessKey: env.R2_SECRET_ACCESS_KEY,
      bucketName: env.R2_BUCKET_NAME,
    };
  }
  return null;
}

export function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

export function bytesToBase64Url(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]!);
  }
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function base64UrlToBytes(b64u: string): Uint8Array {
  const padded = b64u.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (b64u.length % 4)) % 4);
  const bin = atob(padded);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

export function decodeBase64Strict(b64: string): Uint8Array | null {
  try {
    const cleaned = b64.trim();
    if (cleaned.length === 0) return new Uint8Array(0);
    const bin = atob(cleaned);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      out[i] = bin.charCodeAt(i);
    }
    return out;
  } catch {
    return null;
  }
}

export async function sha256Bytes(data: Uint8Array): Promise<Uint8Array> {
  const buf = new Uint8Array(data.byteLength);
  buf.set(data);
  const digest = await crypto.subtle.digest("SHA-256", buf);
  return new Uint8Array(digest);
}

export async function sha256Hex(data: Uint8Array): Promise<string> {
  return bytesToHex(await sha256Bytes(data));
}

export async function sha256Base64Url(data: Uint8Array): Promise<string> {
  return bytesToBase64Url(await sha256Bytes(data));
}

/**
 * Canonical JSON serialization preserving JSON Schema instance equality
 * (member order independent, numeric normalization via JS Number).
 */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return "[" + value.map((v) => canonicalJson(v)).join(",") + "]";
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj)
    .filter((k) => obj[k] !== undefined)
    .sort();
  return "{" + keys.map((k) => JSON.stringify(k) + ":" + canonicalJson(obj[k])).join(",") + "}";
}

export async function canonicalHashHex(value: unknown): Promise<string> {
  return sha256Hex(encoder.encode(canonicalJson(value)));
}

// --- HMAC signing for Worker transfer tokens & MCP requestState ---

async function importHmacKey(secret: string, usage: KeyUsage[]): Promise<CryptoKey> {
  return crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    usage,
  );
}

function signingSecret(env: WorkerEnv): string {
  return env.CLOUDBUILD_TOKEN || env.R2_SECRET_ACCESS_KEY || "cloudbuild-ephemeral-dev-key";
}

export async function signToken<T extends object>(env: WorkerEnv, payload: T): Promise<string> {
  const payloadB64 = bytesToBase64Url(encoder.encode(JSON.stringify(payload)));
  const key = await importHmacKey(signingSecret(env), ["sign"]);
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, encoder.encode(payloadB64)));
  return `${payloadB64}.${bytesToBase64Url(sig)}`;
}

export async function verifyToken<T>(env: WorkerEnv, token: string): Promise<T | null> {
  const dot = token.indexOf(".");
  if (dot <= 0 || dot !== token.lastIndexOf(".")) return null;
  const payloadB64 = token.slice(0, dot);
  const sigB64 = token.slice(dot + 1);
  try {
    const sig = base64UrlToBytes(sigB64);
    const key = await importHmacKey(signingSecret(env), ["verify"]);
    const sigBuf = new Uint8Array(sig.byteLength);
    sigBuf.set(sig);
    const ok = await crypto.subtle.verify("HMAC", key, sigBuf, encoder.encode(payloadB64));
    if (!ok) return null;
    const json = new TextDecoder().decode(base64UrlToBytes(payloadB64));
    return JSON.parse(json) as T;
  } catch {
    return null;
  }
}

// --- AWS SigV4 Presigned R2 URLs (pure Web Crypto, zero dependencies) ---

async function hmacRaw(key: Uint8Array | string, data: string): Promise<Uint8Array> {
  const keyBytes = typeof key === "string" ? encoder.encode(key) : key;
  const keyBuf = new Uint8Array(keyBytes.byteLength);
  keyBuf.set(keyBytes);
  const cryptoKey = await crypto.subtle.importKey(
    "raw",
    keyBuf,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(data)));
}

function rfc3986Encode(str: string): string {
  return encodeURIComponent(str).replace(/[!'()*]/g, (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase());
}

/**
 * Generate an AWS SigV4 presigned URL for Cloudflare R2 (`PUT` or `GET`).
 */
export async function presignR2Url(
  cfg: R2PresignConfig,
  opts: {
    method: "GET" | "PUT";
    key: string;
    expiresInSeconds: number;
    contentType?: string;
  },
): Promise<{ url: string; expiresAt: string; headers?: Record<string, string> }> {
  const now = new Date();
  const expiresSec = Math.max(60, Math.min(opts.expiresInSeconds, 3600));
  const expiresAt = new Date(now.getTime() + expiresSec * 1000).toISOString();

  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const region = "auto";
  const service = "s3";
  const host = `${cfg.accountId}.r2.cloudflarestorage.com`;
  const encodedKey = opts.key
    .split("/")
    .map((seg) => rfc3986Encode(seg))
    .join("/");
  const canonicalUri = `/${rfc3986Encode(cfg.bucketName)}/${encodedKey}`;

  const signedHeadersList = opts.contentType ? ["content-type", "host"] : ["host"];
  const signedHeaders = signedHeadersList.join(";");
  const credentialScope = `${dateStamp}/${region}/${service}/aws4_request`;

  const queryParams: Array<[string, string]> = [
    ["X-Amz-Algorithm", "AWS4-HMAC-SHA256"],
    ["X-Amz-Credential", `${cfg.accessKeyId}/${credentialScope}`],
    ["X-Amz-Date", amzDate],
    ["X-Amz-Expires", String(expiresSec)],
    ["X-Amz-SignedHeaders", signedHeaders],
  ];
  queryParams.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  const canonicalQuery = queryParams
    .map(([k, v]) => `${rfc3986Encode(k)}=${rfc3986Encode(v)}`)
    .join("&");

  const canonicalHeaders = opts.contentType
    ? `content-type:${opts.contentType}\nhost:${host}\n`
    : `host:${host}\n`;

  const canonicalRequest = [
    opts.method,
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    "UNSIGNED-PAYLOAD",
  ].join("\n");

  const canonicalRequestHash = await sha256Hex(encoder.encode(canonicalRequest));
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, credentialScope, canonicalRequestHash].join("\n");

  const kDate = await hmacRaw(`AWS4${cfg.secretAccessKey}`, dateStamp);
  const kRegion = await hmacRaw(kDate, region);
  const kService = await hmacRaw(kRegion, service);
  const kSigning = await hmacRaw(kService, "aws4_request");
  const signature = bytesToHex(await hmacRaw(kSigning, stringToSign));

  const url = `https://${host}${canonicalUri}?${canonicalQuery}&X-Amz-Signature=${signature}`;
  return {
    url,
    expiresAt,
    ...(opts.contentType ? { headers: { "Content-Type": opts.contentType } } : {}),
  };
}

// --- R2 Download with RFC 9110 Range (206) support ---

export interface DownloadTokenPayload {
  kind: "download";
  key: string;
  filename: string;
  mimeType: string;
  exp: number;
}

export async function mintDownloadTarget(
  env: WorkerEnv,
  origin: string,
  opts: {
    key: string;
    filename: string;
    mimeType: string;
    size: number;
    sha256Base64Url?: string;
    ttlSeconds?: number;
  },
): Promise<{
  name: string;
  mimeType: string;
  size: number;
  digest?: { algorithm: "sha-256"; value: string };
  url?: string;
  path?: string;
  credentials: "omit" | "include";
  expiresAt: string;
  directUrl: string;
}> {
  const ttlSec = opts.ttlSeconds ?? 900;
  const presign = getR2PresignConfig(env);
  if (presign) {
    const signed = await presignR2Url(presign, {
      method: "GET",
      key: opts.key,
      expiresInSeconds: ttlSec,
    });
    return {
      name: opts.filename,
      mimeType: opts.mimeType,
      size: opts.size,
      ...(opts.sha256Base64Url
        ? { digest: { algorithm: "sha-256", value: opts.sha256Base64Url } }
        : {}),
      url: signed.url,
      credentials: "omit",
      expiresAt: signed.expiresAt,
      directUrl: signed.url,
    };
  }

  const exp = Date.now() + ttlSec * 1000;
  const token = await signToken<DownloadTokenPayload>(env, {
    kind: "download",
    key: opts.key,
    filename: opts.filename,
    mimeType: opts.mimeType,
    exp,
  });
  const path = `/downloads/${token}`;
  return {
    name: opts.filename,
    mimeType: opts.mimeType,
    size: opts.size,
    ...(opts.sha256Base64Url
      ? { digest: { algorithm: "sha-256", value: opts.sha256Base64Url } }
      : {}),
    path,
    credentials: "include",
    expiresAt: new Date(exp).toISOString(),
    directUrl: `${origin.replace(/\/+$/, "")}/mcp${path}`,
  };
}

export async function handleSignedDownload(
  request: Request,
  env: WorkerEnv,
  token: string,
): Promise<Response> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("method not allowed", { status: 405 });
  }
  if (!env.ARTIFACTS) {
    return new Response("R2 artifacts bucket not configured", { status: 503 });
  }
  const payload = await verifyToken<DownloadTokenPayload>(env, token);
  if (!payload || payload.kind !== "download" || payload.exp < Date.now()) {
    return new Response("invalid or expired download token", { status: 403 });
  }

  const rangeHeader = request.headers.get("Range");
  let r2Range: R2Range | undefined;
  if (rangeHeader) {
    const m = /^bytes=(\d*)-(\d*)$/.exec(rangeHeader.trim());
    if (m) {
      const startStr = m[1] ?? "";
      const endStr = m[2] ?? "";
      if (startStr !== "" && endStr !== "") {
        const offset = Number(startStr);
        const end = Number(endStr);
        if (Number.isFinite(offset) && Number.isFinite(end) && end >= offset) {
          r2Range = { offset, length: end - offset + 1 };
        }
      } else if (startStr !== "") {
        const offset = Number(startStr);
        if (Number.isFinite(offset)) {
          r2Range = { offset };
        }
      } else if (endStr !== "") {
        const suffix = Number(endStr);
        if (Number.isFinite(suffix) && suffix > 0) {
          r2Range = { suffix };
        }
      }
    }
  }

  if (request.method === "HEAD") {
    const head = await env.ARTIFACTS.head(payload.key);
    if (!head) return new Response("not found", { status: 404 });
    return new Response(null, {
      status: 200,
      headers: {
        "Content-Type": payload.mimeType,
        "Content-Length": String(head.size),
        "Accept-Ranges": "bytes",
        ETag: head.httpEtag,
      },
    });
  }

  const obj = await env.ARTIFACTS.get(payload.key, r2Range ? { range: r2Range } : undefined).catch(
    () => null,
  );
  if (!obj) {
    return new Response(r2Range ? "range not satisfiable" : "not found", {
      status: r2Range ? 416 : 404,
    });
  }

  const headers = new Headers();
  headers.set("Content-Type", payload.mimeType);
  headers.set("Accept-Ranges", "bytes");
  headers.set("ETag", obj.httpEtag);
  headers.set("Content-Disposition", `attachment; filename="${payload.filename.replace(/["\\\r\n]/g, "_")}"`);

  if (r2Range && obj.size === 0) {
    return new Response("range not satisfiable", { status: 416 });
  }

  if (r2Range && obj.range) {
    const r = obj.range as { offset?: number; length?: number; suffix?: number };
    const start =
      typeof r.offset === "number"
        ? r.offset
        : typeof r.suffix === "number"
          ? Math.max(0, obj.size - r.suffix)
          : 0;
    const len = typeof r.length === "number" ? r.length : obj.size - start;
    const end = Math.min(obj.size - 1, start + len - 1);
    headers.set("Content-Range", `bytes ${start}-${end}/${obj.size}`);
    headers.set("Content-Length", String(Math.max(0, end - start + 1)));
    return new Response(obj.body, { status: 206, headers });
  }

  headers.set("Content-Length", String(obj.size));
  return new Response(obj.body, { status: 200, headers });
}

// --- Fleet-wide R2-backed Bazel HTTP Remote Cache (/cas/{sha256}, /ac/{sha256}) ---

export async function handleBazelR2Cache(request: Request, env: WorkerEnv): Promise<Response> {
  if (!env.ARTIFACTS) {
    return new Response("R2 artifacts bucket not configured", { status: 503 });
  }
  const url = new URL(request.url);
  const isCas = url.pathname.startsWith("/cas/");
  const prefix = isCas ? "cas" : "ac";
  const hash = url.pathname.slice(isCas ? 5 : 4).toLowerCase();
  if (!SHA256_RE.test(hash)) {
    return new Response("invalid sha256 digest", { status: 400 });
  }
  const key = `${prefix}/${hash}`;

  if (request.method === "HEAD") {
    const head = await env.ARTIFACTS.head(key);
    if (!head) return new Response(null, { status: 404 });
    return new Response(null, {
      status: 200,
      headers: { "Content-Length": String(head.size), ETag: head.httpEtag },
    });
  }

  if (request.method === "GET") {
    const obj = await env.ARTIFACTS.get(key);
    if (!obj) return new Response("not found", { status: 404 });
    return new Response(obj.body, {
      status: 200,
      headers: {
        "Content-Type": "application/octet-stream",
        "Content-Length": String(obj.size),
        ETag: obj.httpEtag,
      },
    });
  }

  if (request.method === "PUT") {
    const buf = new Uint8Array(await request.arrayBuffer());
    if (isCas) {
      const actual = await sha256Hex(buf);
      if (actual !== hash) {
        return new Response(`sha256 mismatch: expected ${hash}, got ${actual}`, { status: 400 });
      }
    }
    await env.ARTIFACTS.put(key, buf, {
      httpMetadata: { contentType: "application/octet-stream" },
      customMetadata: { sha256: hash },
    });
    return new Response(null, { status: 200 });
  }

  return new Response("method not allowed", { status: 405 });
}

// --- Bulk LZ4 Sync Pack Presigned URLs (client -> R2 -> container/agent; zero WS file transfer!) ---

interface SyncPackTokenPayload {
  k: string;
  op: "put" | "get";
  exp: number;
}

const SYNC_PACK_TTL_SECONDS = 900; // 15 minutes

/**
 * `POST /sync/presign`
 * Accepts `{ packs: [{ hash: string }] }` (64-char hex BLAKE3 pack hashes) and returns
 * `{ packs: [{ hash, already_present, put_url, get_url, expires_at }] }`.
 *
 * Uses native AWS SigV4 R2 presigned URLs when R2 S3 keys are configured, or zero-config
 * HMAC-signed streaming Worker->R2 URLs otherwise.
 */
export async function handleSyncPresign(
  request: Request,
  env: WorkerEnv,
  origin: string,
): Promise<Response> {
  if (request.method !== "POST") {
    return new Response("method not allowed", { status: 405 });
  }
  if (!env.ARTIFACTS) {
    return Response.json({ error: "R2 ARTIFACTS bucket not configured" }, { status: 503 });
  }

  let body: { packs?: Array<{ hash?: string }> };
  try {
    body = (await request.json()) as { packs?: Array<{ hash?: string }> };
  } catch {
    return Response.json({ error: "invalid JSON body" }, { status: 400 });
  }

  const reqPacks = Array.isArray(body.packs) ? body.packs : [];
  if (reqPacks.length === 0 || reqPacks.length > 512) {
    return Response.json({ error: "packs must contain 1..512 entries" }, { status: 400 });
  }

  const presignCfg = getR2PresignConfig(env);
  const expMs = Date.now() + SYNC_PACK_TTL_SECONDS * 1000;
  const expiresAtIso = new Date(expMs).toISOString();

  const results = await Promise.all(
    reqPacks.map(async (item) => {
      const hash = typeof item?.hash === "string" ? item.hash.trim().toLowerCase() : "";
      if (!SHA256_RE.test(hash)) {
        throw new Error(`invalid pack hash: ${hash}`);
      }
      const key = `sync-packs/${hash}.lz4`;
      const head = await env.ARTIFACTS!.head(key);
      const already_present = head !== null;

      if (presignCfg) {
        const [putSigned, getSigned] = await Promise.all([
          already_present
            ? Promise.resolve(null)
            : presignR2Url(presignCfg, {
                method: "PUT",
                key,
                expiresInSeconds: SYNC_PACK_TTL_SECONDS,
              }),
          presignR2Url(presignCfg, {
            method: "GET",
            key,
            expiresInSeconds: SYNC_PACK_TTL_SECONDS,
          }),
        ]);
        return {
          hash,
          already_present,
          put_url: putSigned?.url ?? null,
          get_url: getSigned.url,
          expires_at: getSigned.expiresAt,
        };
      }

      const [putTok, getTok] = await Promise.all([
        already_present
          ? Promise.resolve(null)
          : signToken<SyncPackTokenPayload>(env, { k: key, op: "put", exp: expMs }),
        signToken<SyncPackTokenPayload>(env, { k: key, op: "get", exp: expMs }),
      ]);
      return {
        hash,
        already_present,
        put_url: putTok ? `${origin}/sync/packs/${putTok}` : null,
        get_url: `${origin}/sync/packs/${getTok}`,
        expires_at: expiresAtIso,
      };
    }),
  ).catch((err: unknown) => {
    const message = err instanceof Error ? err.message : String(err);
    return { error: message };
  });

  if (!Array.isArray(results)) {
    return Response.json(results, { status: 400 });
  }
  return Response.json({ ok: true, packs: results });
}

/**
 * `PUT /sync/packs/:token` and `GET /sync/packs/:token`
 * Self-authenticating presigned streaming endpoints backed directly by `env.ARTIFACTS` R2.
 */
export async function handleSyncPackTransfer(
  request: Request,
  env: WorkerEnv,
  token: string,
): Promise<Response> {
  if (!env.ARTIFACTS) {
    return new Response("R2 ARTIFACTS bucket not configured", { status: 503 });
  }
  const payload = await verifyToken<SyncPackTokenPayload>(env, token);
  if (!payload || typeof payload.k !== "string" || !payload.k.startsWith("sync-packs/")) {
    return new Response("invalid or tampered presigned token", { status: 403 });
  }
  if (Date.now() > payload.exp) {
    return new Response("presigned URL expired", { status: 403 });
  }

  if (request.method === "PUT") {
    if (payload.op !== "put") {
      return new Response("token not authorized for PUT", { status: 403 });
    }
    if (!request.body) {
      return new Response("missing request body", { status: 400 });
    }
    await env.ARTIFACTS.put(payload.k, request.body, {
      httpMetadata: { contentType: "application/x-cloudbuild-blobs-lz4" },
    });
    return Response.json({ ok: true, key: payload.k });
  }

  if (request.method === "GET") {
    if (payload.op !== "get") {
      return new Response("token not authorized for GET", { status: 403 });
    }
    const obj = await env.ARTIFACTS.get(payload.k);
    if (!obj) {
      return new Response("pack not found", { status: 404 });
    }
    return new Response(obj.body, {
      status: 200,
      headers: {
        "Content-Type": "application/x-cloudbuild-blobs-lz4",
        "Content-Length": String(obj.size),
        "Cache-Control": "private, max-age=600",
      },
    });
  }

  return new Response("method not allowed", { status: 405 });
}
