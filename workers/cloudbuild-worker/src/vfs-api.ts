// Content-addressed blob, multipart upload, and CCFS0003 tree manifest API for cloudbuild-vfs.
// Backed by R2 (`env.ARTIFACTS`) and tracked by the SQLite Durable Object (`env.CACHE_LEDGER`).
//
// Enforces the formal invariants in `spec/vfs/*.spock`:
// - content-integrity.spock: every PUT /api/b/:hash and multipart upload is BLAKE3-verified before commit
// - publish-before-manifest.spock: PUT /api/m/:name parses CCFS0003 refs server-side and rejects missing blobs (409)
// - root-publish-race.spock: root serves check etag binding from the ledger before returning bytes

import { blake3 } from "@noble/hashes/blake3.js";
import type { WorkerEnv } from "./build-box.ts";
import {
  type BlobRef,
  blobKey,
  rootKey,
  stagingKey,
} from "./vfs-keys.ts";
import { ManifestDecodeError, manifestBlobRefs, toHex } from "./vfs-manifest.ts";
import type { RootKind } from "./vfs-stats.ts";

const HEX_64 = /^[0-9a-f]{64}$/;
const NAME_SAFE = /^[a-zA-Z0-9._-]{1,128}$/;
const UPLOAD_NONCE = /^[0-9a-f-]{36}$/;

function getLedger(env: WorkerEnv) {
  if (!env.CACHE_LEDGER) {
    return null;
  }
  return env.CACHE_LEDGER.getByName("ledger");
}

function parseStagedUpload(
  hash: string,
  encodedToken: string,
): { hash: string; key: string; uploadId: string } | Response {
  if (!HEX_64.test(hash)) {
    return new Response("invalid hash", { status: 400 });
  }
  const token = decodeURIComponent(encodedToken);
  const dot = token.indexOf(".");
  const nonce = dot >= 0 ? token.slice(0, dot) : "";
  if (dot < 0 || !UPLOAD_NONCE.test(nonce)) {
    return new Response("invalid upload id", { status: 400 });
  }
  return { hash, key: stagingKey(hash, nonce), uploadId: token.slice(dot + 1) };
}

async function hashR2Object(bucket: R2Bucket, key: string): Promise<string | null> {
  const object = await bucket.get(key);
  if (object === null) return null;
  const hasher = blake3.create();
  const reader = object.body.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (value) hasher.update(value);
  }
  return toHex(hasher.digest());
}

async function serveObject(
  request: Request,
  bucket: R2Bucket,
  key: string,
  cacheControl: string,
  etag: string | null = null,
): Promise<Response> {
  const wanted = (o: { etag?: string } | null): boolean =>
    o !== null && (etag === null || o.etag === etag);
  if (request.method === "HEAD") {
    const head = await bucket.head(key);
    if (!wanted(head)) return new Response(null, { status: 404 });
    return new Response(null, {
      status: 200,
      headers: { "content-length": String(head?.size ?? 0) },
    });
  }
  const object = await bucket.get(key);
  if (object === null || !wanted(object)) {
    return new Response("not found", { status: 404 });
  }
  return new Response(object.body, {
    status: 200,
    headers: {
      "content-type": "application/octet-stream",
      "content-length": String(object.size),
      "cache-control": cacheControl,
    },
  });
}

async function serveRoot(
  request: Request,
  env: WorkerEnv,
  kind: RootKind,
  name: string,
): Promise<Response> {
  const ledger = getLedger(env);
  if (!ledger || !env.ARTIFACTS) {
    return new Response("vfs ledger unavailable", { status: 503 });
  }
  const lookup = await ledger.use(kind, name);
  if (!lookup.live) {
    return request.method === "HEAD"
      ? new Response(null, { status: 404 })
      : new Response("not found", { status: 404 });
  }
  return serveObject(request, env.ARTIFACTS, rootKey(kind, name), "no-store", lookup.etag);
}

async function publishRoot(
  env: WorkerEnv,
  kind: RootKind,
  name: string,
  body: Uint8Array,
  refs: BlobRef[],
): Promise<Response> {
  const ledger = getLedger(env);
  if (!ledger || !env.ARTIFACTS) {
    return new Response("vfs ledger unavailable", { status: 503 });
  }
  if (typeof (ledger as unknown as { beginPublishRoot?: unknown }).beginPublishRoot === "function") {
    const pre = await ledger.beginPublishRoot(kind, name, refs);
    if (!pre.ok) {
      return Response.json(
        {
          error: "references missing blobs",
          missing: pre.missing.slice(0, 100),
          count: pre.missing.length,
        },
        { status: 409 },
      );
    }
  }
  const key = rootKey(kind, name);
  const stored = await env.ARTIFACTS.put(key, body);
  const result = await ledger.publish(kind, name, body.byteLength, refs, stored?.etag ?? null);
  if (!result.ok) {
    // Only clean up the object we wrote if no live root exists and no concurrent writer replaced it.
    if (!result.rootLive) {
      const current = await env.ARTIFACTS.head(key);
      if (current && (!stored?.etag || current.etag === stored.etag)) {
        await env.ARTIFACTS.delete(key);
      }
    }
    return Response.json(
      {
        error: "references missing blobs",
        missing: result.missing.slice(0, 100),
        count: result.missing.length,
      },
      { status: 409 },
    );
  }
  return new Response("ok", { status: 200 });
}

export async function handleVfsApiRequest(
  request: Request,
  env: WorkerEnv,
  pathname: string,
): Promise<Response> {
  if (pathname === "/api/health" && request.method === "GET") {
    return new Response("ok\n", { status: 200 });
  }

  const ledger = getLedger(env);
  if (!ledger || !env.ARTIFACTS) {
    return new Response("vfs cache ledger unavailable", { status: 503 });
  }

  if (pathname === "/api/stats" && request.method === "GET") {
    return Response.json(await ledger.stats());
  }

  if (pathname.startsWith("/api/admin/")) {
    const hdr =
      request.headers.get("x-cloudbuild-request") ??
      request.headers.get("x-cloudcache-request");
    if (hdr !== "1") {
      return new Response("missing x-cloudbuild-request header", { status: 400 });
    }
    if (pathname === "/api/admin/collect" && request.method === "POST") {
      await ledger.ensureIndexed();
      return Response.json(await ledger.collect());
    }
    return new Response("not found", { status: 404 });
  }

  // Batch existence check: POST /api/has  body: ["<hash>", ...] -> { "missing": [...] }
  if (pathname === "/api/has" && request.method === "POST") {
    const hashes: unknown = await request.json();
    if (!Array.isArray(hashes) || hashes.length > 200) {
      return new Response("expected JSON array of <= 200 hashes", { status: 400 });
    }
    const valid = hashes.filter((h): h is string => typeof h === "string" && HEX_64.test(h));
    return Response.json({ missing: await ledger.has("b", valid) });
  }

  // Content-addressed blobs & package packs: GET/HEAD/PUT /api/b/<blake3-hex>
  if (pathname.startsWith("/api/b/")) {
    const hash = pathname.slice("/api/b/".length);
    if (!HEX_64.test(hash)) {
      return new Response("invalid hash", { status: 400 });
    }
    if (request.method === "GET" || request.method === "HEAD") {
      return serveObject(
        request,
        env.ARTIFACTS,
        blobKey({ ns: "b", hash }),
        "public, max-age=31536000, immutable",
      );
    }
    if (request.method === "PUT") {
      const body = new Uint8Array(await request.arrayBuffer());
      const actual = toHex(blake3(body));
      if (actual !== hash) {
        return new Response(`hash mismatch: expected ${hash}, got ${actual}`, { status: 400 });
      }
      const epoch = await ledger.beginUpload("b", hash);
      await env.ARTIFACTS.put(blobKey({ ns: "b", hash }), body);
      const committed = await ledger.finishUpload("b", hash, body.byteLength, epoch);
      if (committed === false) {
        return new Response("blob upload invalidated by concurrent collection", { status: 409 });
      }
      return new Response("ok", { status: 200 });
    }
    return new Response("method not allowed", { status: 405 });
  }

  // Multipart upload for large standalone blobs (> 32 MiB):
  //   POST /api/mp/:hash/start
  //   PUT  /api/mp/:hash/:uploadId/:part
  //   POST /api/mp/:hash/:uploadId/complete
  if (pathname.startsWith("/api/mp/")) {
    const parts = pathname.slice("/api/mp/".length).split("/");
    const hash = parts[0] ?? "";
    if (parts.length === 2 && parts[1] === "start" && request.method === "POST") {
      if (!HEX_64.test(hash)) {
        return new Response("invalid hash", { status: 400 });
      }
      await ledger.beginUpload("b", hash);
      const nonce = crypto.randomUUID();
      const upload = await env.ARTIFACTS.createMultipartUpload(stagingKey(hash, nonce));
      return Response.json({ uploadId: `${nonce}.${upload.uploadId}` });
    }
    if (parts.length === 3 && parts[2] === "complete" && request.method === "POST") {
      const staged = parseStagedUpload(hash, parts[1] ?? "");
      if (staged instanceof Response) return staged;
      const body = (await request.json()) as { parts: R2UploadedPart[] };
      await env.ARTIFACTS.resumeMultipartUpload(staged.key, staged.uploadId).complete(body.parts);
      try {
        const actual = await hashR2Object(env.ARTIFACTS, staged.key);
        if (actual !== staged.hash) {
          return new Response(`hash mismatch: expected ${staged.hash}, got ${actual}`, {
            status: 400,
          });
        }
        const object = await env.ARTIFACTS.get(staged.key);
        if (object === null) {
          return new Response("upload vanished", { status: 409 });
        }
        const epoch = await ledger.beginUpload("b", staged.hash);
        const sized = new FixedLengthStream(object.size);
        await Promise.all([
          object.body.pipeTo(sized.writable),
          env.ARTIFACTS.put(blobKey({ ns: "b", hash: staged.hash }), sized.readable),
        ]);
        const committed = await ledger.finishUpload("b", staged.hash, object.size, epoch);
        if (committed === false) {
          return new Response("blob upload invalidated by concurrent collection", { status: 409 });
        }
        return new Response("ok", { status: 200 });
      } finally {
        await env.ARTIFACTS.delete(staged.key);
      }
    }
    if (parts.length === 3 && request.method === "PUT") {
      const staged = parseStagedUpload(hash, parts[1] ?? "");
      if (staged instanceof Response) return staged;
      const partNumber = Number(parts[2]);
      if (!Number.isInteger(partNumber) || partNumber < 1) {
        return new Response("invalid partNumber", { status: 400 });
      }
      const upload = env.ARTIFACTS.resumeMultipartUpload(staged.key, staged.uploadId);
      const uploaded = await upload.uploadPart(partNumber, request.body ?? new Uint8Array());
      return Response.json({ partNumber: uploaded.partNumber, etag: uploaded.etag });
    }
    return new Response("not found", { status: 404 });
  }

  // Named CCFS0003 tree manifests: GET/HEAD/PUT /api/m/:name
  if (pathname.startsWith("/api/m/")) {
    const name = pathname.slice("/api/m/".length);
    if (!NAME_SAFE.test(name)) {
      return new Response("invalid manifest name", { status: 400 });
    }
    if (request.method === "GET" || request.method === "HEAD") {
      return serveRoot(request, env, "tree", name);
    }
    if (request.method === "PUT") {
      const body = new Uint8Array(await request.arrayBuffer());
      let refs: BlobRef[];
      try {
        refs = manifestBlobRefs(body).map((h) => ({ ns: "b" as const, hash: h }));
      } catch (error) {
        if (error instanceof ManifestDecodeError) {
          return new Response(error.message, { status: 400 });
        }
        throw error;
      }
      return publishRoot(env, "tree", name, body, refs);
    }
    return new Response("method not allowed", { status: 405 });
  }

  return new Response("not found", { status: 404 });
}
