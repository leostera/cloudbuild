import { describe, expect, test } from "bun:test";
import { blake3 } from "@noble/hashes/blake3.js";

import { authorizeRequest, constantTimeEqual } from "./auth.ts";
import { blake3Hex } from "./blake3.ts";
import type { WorkerEnv } from "./build-box.ts";
import { handleControlApiRequest } from "./control-api.ts";
import { renderDashboardResponse } from "./dashboard.ts";
import { EXT_FILES, EXT_TASKS, handleMcpRequest } from "./mcp.ts";
import { handleVfsApiRequest } from "./vfs-api.ts";
import { ManifestDecodeError, manifestBlobRefs, toHex } from "./vfs-manifest.ts";
import {
  encodeProbesHeader,
  nodeHasShellPrereq,
  parseConstraintsFromHeaders,
  parseConstraintsFromObject,
  routeBuild,
  versionSatisfiesMin,
  type CapabilityProbe,
  type LiveNodeView,
} from "./mesh-router.ts";
import {
  DEFAULT_CLUSTER_CONFIG,
  getClusterConfig,
  normalizeClusterConfig,
  recordBuildSession,
  recordMeshNode,
  recordWorkspaceSnapshot,
  setClusterConfig,
  type JsonValue,
  type KeystoneServiceRpc,
  type TupleKey,
} from "./metadata.ts";
import {
  canonicalHashHex,
  handleBazelR2Cache,
  presignR2Url,
  sha256Hex,
  signToken,
  verifyToken,
} from "./r2-storage.ts";

const WORKSPACE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

function createMockKeystone(): KeystoneServiceRpc {
  const store = new Map<string, { key: TupleKey; value: JsonValue }>();
  const encode = (key: TupleKey) => JSON.stringify(key);
  const matchesPrefix = (key: TupleKey, prefix: TupleKey) =>
    prefix.length <= key.length &&
    prefix.every((item, i) => JSON.stringify(item) === JSON.stringify(key[i]));

  return {
    open() {
      return {
        async get(key) {
          const hit = store.get(encode(key));
          return hit ? { found: true, value: hit.value } : { found: false };
        },
        async put(key, value) {
          store.set(encode(key), { key, value });
          return { ok: true };
        },
        async scan(prefix, options) {
          const matched = [...store.values()]
            .filter((e) => matchesPrefix(e.key, prefix))
            .sort((a, b) => encode(a.key).localeCompare(encode(b.key)));
          if (options?.direction === "desc") {
            matched.reverse();
          }
          const limit = options?.limit ?? 50;
          return { entries: matched.slice(0, limit), cursor: null };
        },
        async count(prefix) {
          const count = [...store.values()].filter((e) => matchesPrefix(e.key, prefix)).length;
          return { count };
        },
      };
    },
  };
}

function sampleNodes(nowMs: number): LiveNodeView[] {
  return [
    {
      node_id: "mac-01",
      online: true,
      capabilities: {
        node_id: "mac-01",
        hostname: "mac-01.local",
        os: "macos",
        arch: "aarch64",
        cpu_cores: 24,
        total_memory_mb: 131_072,
        gpus: [{ vendor: "apple", model: "Apple M2 Ultra" }],
        toolchains: ["cargo", "rustc", "bun", "node", "xcodebuild"],
        tags: ["ios-signing", "xcode", "apple-silicon"],
        max_concurrency: 4,
        protocol_version: 1,
      },
      telemetry: {
        load_avg_1m: 1.5,
        free_memory_mb: 90_000,
        disk_free_gb: 800,
        active_jobs: 0,
        warm_workspaces: ["ios-app"],
        uptime_secs: 3600,
      },
      connected_at: new Date(nowMs - 60_000).toISOString(),
      last_seen_at: new Date(nowMs).toISOString(),
      last_heartbeat_ms: nowMs,
      total_jobs: 12,
    },
    {
      node_id: "linux-gpu-01",
      online: true,
      capabilities: {
        node_id: "linux-gpu-01",
        hostname: "linux-gpu-01",
        os: "linux",
        arch: "x86_64",
        cpu_cores: 16,
        total_memory_mb: 65_536,
        gpus: [{ vendor: "nvidia", model: "RTX 4090", vram_mb: 24_576 }],
        toolchains: ["cargo", "rustc", "bun", "nvcc", "docker"],
        tags: ["gpu", "cuda", "cuda:sm89"],
        max_concurrency: 4,
        protocol_version: 1,
      },
      telemetry: {
        load_avg_1m: 0.8,
        free_memory_mb: 48_000,
        disk_free_gb: 500,
        active_jobs: 0,
        warm_workspaces: ["ml-engine"],
        uptime_secs: 7200,
      },
      connected_at: new Date(nowMs - 120_000).toISOString(),
      last_seen_at: new Date(nowMs).toISOString(),
      last_heartbeat_ms: nowMs,
      total_jobs: 5,
    },
  ];
}

describe("worker auth", () => {
  test("fails closed when no auth mechanism is configured", async () => {
    const req = new Request("https://build.example.com/ws", {
      headers: { Authorization: "Bearer anything" },
    });
    const res = await authorizeRequest(req, {});
    expect(res.ok).toBe(false);
    if (!res.ok) {
      expect(res.status).toBe(503);
    }
  });

  test("accepts matching bearer token and rejects wrong or missing token", async () => {
    const env = { CLOUDBUILD_TOKEN: "super-secret-token" };

    const okRes = await authorizeRequest(
      new Request("https://build.example.com/ws", {
        headers: { Authorization: "Bearer super-secret-token" },
      }),
      env,
    );
    expect(okRes).toEqual({ ok: true, method: "bearer" });

    const wrongRes = await authorizeRequest(
      new Request("https://build.example.com/ws", {
        headers: { Authorization: "Bearer wrong-token" },
      }),
      env,
    );
    expect(wrongRes.ok).toBe(false);
    if (!wrongRes.ok) {
      expect(wrongRes.status).toBe(401);
    }

    const missingRes = await authorizeRequest(new Request("https://build.example.com/ws"), env);
    expect(missingRes.ok).toBe(false);
  });

  test("constantTimeEqual handles same and different lengths", () => {
    expect(constantTimeEqual("abc", "abc")).toBe(true);
    expect(constantTimeEqual("abc", "abd")).toBe(false);
    expect(constantTimeEqual("abc", "abcd")).toBe(false);
  });

  test("workspace id regex matches Rust protocol invariant", () => {
    expect(WORKSPACE_ID_RE.test("my-app_01")).toBe(true);
    expect(WORKSPACE_ID_RE.test("../escape")).toBe(false);
    expect(WORKSPACE_ID_RE.test("Upper")).toBe(false);
    expect(WORKSPACE_ID_RE.test("")).toBe(false);
  });
});

describe("mesh router", () => {
  test("routes ios-signing builds strictly to mac-01", () => {
    const now = Date.now();
    const parsed = parseConstraintsFromHeaders(
      new Headers({ "X-Cloudbuild-Require": "ios-signing,xcode" }),
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    const decision = routeBuild(parsed.constraints, "ios-app", sampleNodes(now), now);
    expect(decision.kind).toBe("agent");
    if (decision.kind === "agent") {
      expect(decision.node_id).toBe("mac-01");
    }
  });

  test("routes linux GPU builds to linux-gpu-01", () => {
    const now = Date.now();
    const parsed = parseConstraintsFromHeaders(
      new Headers({ "X-Cloudbuild-Os": "linux", "X-Cloudbuild-Gpu": "true" }),
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    const decision = routeBuild(parsed.constraints, "ml-engine", sampleNodes(now), now);
    expect(decision.kind).toBe("agent");
    if (decision.kind === "agent") {
      expect(decision.node_id).toBe("linux-gpu-01");
    }
  });

  test("prefers warm workspace affinity over slightly higher free RAM", () => {
    const now = Date.now();
    const parsed = parseConstraintsFromHeaders(new Headers());
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    const decision = routeBuild(parsed.constraints, "ml-engine", sampleNodes(now), now);
    expect(decision.kind).toBe("agent");
    if (decision.kind === "agent") {
      expect(decision.node_id).toBe("linux-gpu-01");
    }
  });

  test("bursts to Cloudflare Container for generic Linux builds when no mesh node is online", () => {
    const now = Date.now();
    const parsed = parseConstraintsFromHeaders(new Headers({ "X-Cloudbuild-Os": "linux" }));
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    const decision = routeBuild(parsed.constraints, "my-crate", [], now);
    expect(decision.kind).toBe("container");
  });

  test("rejects with 503 when ios-signing or gpu is required and no eligible node is online", () => {
    const now = Date.now();
    const parsed = parseConstraintsFromHeaders(
      new Headers({ "X-Cloudbuild-Require": "ios-signing" }),
    );
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    const linuxOnly = sampleNodes(now).filter((n) => n.node_id !== "mac-01");
    const decision = routeBuild(parsed.constraints, "ios-app", linuxOnly, now);
    expect(decision.kind).toBe("reject");
    if (decision.kind === "reject") {
      expect(decision.status).toBe(503);
      expect(decision.reason).toContain("ios-signing");
    }
  });

  test("prefers idle peer over overloaded warm peer and falls back when all peers are overloaded", () => {
    const now = Date.now();
    const [mac, linux] = sampleNodes(now);
    const busyWarm = {
      ...mac!,
      node_id: "mac-01",
      capabilities: { ...mac!.capabilities, cpu_cores: 20, max_concurrency: 12 },
      telemetry: {
        ...mac!.telemetry!,
        load_avg_1m: 32, // 1.6x cores -> overloaded
        active_jobs: 1,
        warm_workspaces: ["hot-ws"],
      },
    };
    const idlePeer = {
      ...linux!,
      node_id: "mac-02",
      capabilities: {
        ...mac!.capabilities,
        node_id: "mac-02",
        cpu_cores: 10,
        max_concurrency: 6,
      },
      telemetry: {
        ...mac!.telemetry!,
        load_avg_1m: 0.4,
        active_jobs: 0,
        warm_workspaces: [],
      },
    };

    const parsed = parseConstraintsFromHeaders(new Headers({ "X-Cloudbuild-Os": "macos" }));
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;

    // Idle peer beats overloaded warm peer.
    const d1 = routeBuild(parsed.constraints, "hot-ws", [busyWarm, idlePeer], now);
    expect(d1.kind).toBe("agent");
    if (d1.kind === "agent") {
      expect(d1.node_id).toBe("mac-02");
    }

    // If ONLY the overloaded peer is available, still falls back cleanly instead of rejecting.
    const d2 = routeBuild(parsed.constraints, "hot-ws", [busyWarm], now);
    expect(d2.kind).toBe("agent");
    if (d2.kind === "agent") {
      expect(d2.node_id).toBe("mac-01");
      expect(d2.reason).toContain("overloaded fallback");
    }
  });

  test("defers cloud-compatible jobs to Cloudflare Containers when cluster load exceeds 85%", () => {
    const now = Date.now();
    const [, linux] = sampleNodes(now);
    const hotLinux = {
      ...linux!,
      node_id: "linux_01",
      capabilities: { ...linux!.capabilities, cpu_cores: 64, max_concurrency: 16 },
      telemetry: {
        ...linux!.telemetry!,
        load_avg_1m: 58, // 90.6% cluster load (> 85% cloud overflow threshold, < 125% overload)
        active_jobs: 4,
      },
    };

    // Generic Linux job defers to Cloudflare Container instead of overcommitting the hot cluster.
    const linuxReq = parseConstraintsFromHeaders(new Headers({ "X-Cloudbuild-Os": "linux" }));
    expect(linuxReq.ok).toBe(true);
    if (!linuxReq.ok) return;
    const dCloud = routeBuild(linuxReq.constraints, "ws-1", [hotLinux], now);
    expect(dCloud.kind).toBe("container");
    if (dCloud.kind === "container") {
      expect(dCloud.reason).toContain("overflow threshold");
    }

    // GPU job cannot run on Cloudflare Containers -> stays on linux_01.
    const gpuReq = parseConstraintsFromHeaders(
      new Headers({ "X-Cloudbuild-Os": "linux", "X-Cloudbuild-Gpu": "1" }),
    );
    expect(gpuReq.ok).toBe(true);
    if (!gpuReq.ok) return;
    const dGpu = routeBuild(gpuReq.constraints, "ws-1", [hotLinux], now);
    expect(dGpu.kind).toBe("agent");
    if (dGpu.kind === "agent") {
      expect(dGpu.node_id).toBe("linux_01");
    }

    // `--no-container` stays on linux_01 even when cluster load > 85%.
    const noCloudReq = parseConstraintsFromHeaders(
      new Headers({ "X-Cloudbuild-Os": "linux", "X-Cloudbuild-Fallback": "none" }),
    );
    expect(noCloudReq.ok).toBe(true);
    if (!noCloudReq.ok) return;
    const dLocal = routeBuild(noCloudReq.constraints, "ws-1", [hotLinux], now);
    expect(dLocal.kind).toBe("agent");
  });
});

describe("/mcp + KeystoneDB metadata", () => {
  test("serves initialize, tools/list, and KeystoneDB-backed build & node queries", async () => {
    const keystone = createMockKeystone();
    const now = Date.now();
    const mac = sampleNodes(now)[0]!;
    await recordMeshNode(keystone, {
      nodeId: mac.node_id,
      online: true,
      capabilities: mac.capabilities,
      telemetry: mac.telemetry,
      connectedAt: mac.connected_at,
      lastSeenAt: mac.last_seen_at,
    });
    await recordBuildSession(keystone, {
      sessionId: "sess-1",
      workspaceId: "cloudbuild-main",
      imageName: "rust-stable",
      instance: "standard-4",
      startedAt: "2026-12-12T15:00:00.000Z",
      coldStart: true,
      restoredSnapshot: false,
      routedTo: "container:rust-stable",
    });
    await recordWorkspaceSnapshot(
      keystone,
      "cloudbuild-main",
      "rust-stable",
      "2026-12-12T15:01:00.000Z",
    );

    const post = (body: unknown) =>
      handleMcpRequest(
        new Request("https://build.example.com/mcp", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }),
        { KEYSTONE: keystone } as unknown as WorkerEnv,
      );

    const init = (await (await post({ jsonrpc: "2.0", id: 1, method: "initialize" })).json()) as {
      result: {
        serverInfo: { name: string };
        capabilities: { extensions: Record<string, unknown> };
      };
    };
    expect(init.result.serverInfo.name).toBe("cloudbuild");
    expect(init.result.capabilities.extensions[EXT_FILES]).toBeDefined();
    expect(init.result.capabilities.extensions[EXT_TASKS]).toBeDefined();

    const listTools = (
      await (await post({ jsonrpc: "2.0", id: 2, method: "tools/list" })).json()
    ) as { result: { tools: Array<{ name: string; inputSchema: { properties?: Record<string, unknown> } }> } };
    expect(listTools.result.tools.map((t) => t.name)).toEqual([
      "cloudbuild_run",
      "create_upload",
      "get_job",
      "get_job_logs",
      "get_artifact",
      "cancel_job",
      "list_jobs",
      "list_nodes",
      "get_node",
      "route_preview",
      "list_workspaces",
      "list_builds",
      "get_build",
      "build_stats",
      "cluster_status",
      "config_get",
      "config_set",
    ]);
    // Without declaring `io.modelcontextprotocol/files`, `archive` (x-mcp-file) is hidden per SEP-3635.
    const runToolPlain = listTools.result.tools.find((t) => t.name === "cloudbuild_run")!;
    expect(runToolPlain.inputSchema.properties?.archive).toBeUndefined();

    // When client declares `io.modelcontextprotocol/files`, `archive` with `x-mcp-file` is advertised!
    const listToolsWithFiles = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 22,
          method: "tools/list",
          params: {
            _meta: {
              "io.modelcontextprotocol/clientCapabilities": {
                extensions: { [EXT_FILES]: { upload: {}, download: {} } },
              },
            },
          },
        })
      ).json()
    ) as { result: { tools: Array<{ name: string; inputSchema: { properties?: Record<string, unknown> } }> } };
    const runToolFiles = listToolsWithFiles.result.tools.find((t) => t.name === "cloudbuild_run")!;
    expect(runToolFiles.inputSchema.properties?.archive).toBeDefined();

    const nodesRes = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 3,
          method: "tools/call",
          params: { name: "list_nodes", arguments: {} },
        })
      ).json()
    ) as {
      result: { structuredContent: { nodes: Array<{ nodeId: string }> } };
    };
    expect(nodesRes.result.structuredContent.nodes.length).toBe(1);

    const stats = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 4,
          method: "tools/call",
          params: { name: "build_stats", arguments: {} },
        })
      ).json()
    ) as {
      result: { structuredContent: { workspaceCount: number; buildCount: number } };
    };
    expect(stats.result.structuredContent.workspaceCount).toBe(1);
    expect(stats.result.structuredContent.buildCount).toBe(1);

    const got = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 5,
          method: "tools/call",
          params: { name: "get_build", arguments: { session_id: "sess-1" } },
        })
      ).json()
    ) as {
      result: { structuredContent: { found: boolean; build: { workspaceId: string } } };
    };
    expect(got.result.structuredContent.found).toBe(true);
    expect(got.result.structuredContent.build.workspaceId).toBe("cloudbuild-main");
  });
});

describe("R2 CAS, BLAKE3, and SigV4 presigning", () => {
  test("blake3Hex matches official BLAKE3-256 test vectors (empty, short, multi-chunk)", () => {
    expect(blake3Hex(new Uint8Array(0))).toBe(
      "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
    );
    expect(blake3Hex(new TextEncoder().encode("hello world"))).toBe(
      "d74981efa70a0c880b8d8c1985d075dbcbf679b99a5f9914e5aaf96b831a9e24",
    );
    // Verified directly against Rust `blake3::hash` across block & multi-chunk boundaries:
    const vectors: Array<[number, string]> = [
      [64, "4eed7141ea4a5cd4b788606bd23f46e212af9cacebacdc7d1f4c6dc7f2511b98"],
      [1024, "42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7"],
      [1025, "d00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444"],
      [2049, "5f4d72f40d7a5f82b15ca2b2e44b1de3c2ef86c426c95c1af0b6879522563030"],
      [10000, "5f81f9e4ab67627b6b036d5d4e3bc40d9d3daa6fcc2b6dd07ab2bbf0a877da54"],
    ];
    for (const [len, expected] of vectors) {
      const buf = new Uint8Array(len);
      for (let i = 0; i < len; i++) buf[i] = i % 251;
      expect(blake3Hex(buf)).toBe(expected);
    }
  });

  test("canonicalHashHex preserves JSON Schema instance equality regardless of key order", async () => {
    const a = await canonicalHashHex({ b: 2, a: { y: true, x: [1, 2] } });
    const b = await canonicalHashHex({ a: { x: [1, 2], y: true }, b: 2 });
    const c = await canonicalHashHex({ a: { x: [2, 1], y: true }, b: 2 });
    expect(a).toBe(b);
    expect(a).not.toBe(c);
  });

  test("signToken / verifyToken roundtrip and reject tampering", async () => {
    const env = { CLOUDBUILD_TOKEN: "test-secret-123" } as unknown as WorkerEnv;
    const tok = await signToken(env, { kind: "upload", upload_id: "upl_1", exp: 9999999999999 });
    const ok = await verifyToken<{ kind: string; upload_id: string }>(env, tok);
    expect(ok?.upload_id).toBe("upl_1");
    const tampered = tok.slice(0, -1) + (tok.endsWith("A") ? "B" : "A");
    expect(await verifyToken(env, tampered)).toBeNull();
  });

  test("presignR2Url produces a valid AWS SigV4 URL for R2", async () => {
    const signed = await presignR2Url(
      {
        accountId: "abc123",
        accessKeyId: "AKIAEXAMPLE",
        secretAccessKey: "secret-example",
        bucketName: "cloudbuild-artifacts",
      },
      {
        method: "PUT",
        key: "staging/upl_test.tar.gz",
        expiresInSeconds: 300,
        contentType: "application/gzip",
      },
    );
    const u = new URL(signed.url);
    expect(u.hostname).toBe("abc123.r2.cloudflarestorage.com");
    expect(u.pathname).toBe("/cloudbuild-artifacts/staging/upl_test.tar.gz");
    expect(u.searchParams.get("X-Amz-Algorithm")).toBe("AWS4-HMAC-SHA256");
    expect(u.searchParams.get("X-Amz-SignedHeaders")).toBe("content-type;host");
    expect(u.searchParams.get("X-Amz-Signature")?.length).toBe(64);
  });

  test("Bazel HTTP Remote Cache (/cas & /ac) stores and verifies SHA-256 in R2", async () => {
    const objects = new Map<string, Uint8Array>();
    const mockR2 = {
      async head(key: string) {
        const b = objects.get(key);
        return b ? { size: b.byteLength, httpEtag: `"${key}"` } : null;
      },
      async get(key: string) {
        const b = objects.get(key);
        if (!b) return null;
        return { size: b.byteLength, httpEtag: `"${key}"`, body: b };
      },
      async put(key: string, val: Uint8Array) {
        objects.set(key, new Uint8Array(val));
        return null;
      },
    } as unknown as R2Bucket;

    const env = { ARTIFACTS: mockR2 } as unknown as WorkerEnv;
    const payload = new TextEncoder().encode("compiled-object-bytes");
    const hash = await sha256Hex(payload);

    // Mismatched hash rejected with 400
    const bad = await handleBazelR2Cache(
      new Request(`https://build.example.com/cas/${"0".repeat(64)}`, {
        method: "PUT",
        body: payload,
      }),
      env,
    );
    expect(bad.status).toBe(400);

    // Valid hash accepted, HEAD + GET return exact bytes
    const put = await handleBazelR2Cache(
      new Request(`https://build.example.com/cas/${hash}`, {
        method: "PUT",
        body: payload,
      }),
      env,
    );
    expect(put.status).toBe(200);

    const head = await handleBazelR2Cache(
      new Request(`https://build.example.com/cas/${hash}`, { method: "HEAD" }),
      env,
    );
    expect(head.status).toBe(200);
    expect(head.headers.get("Content-Length")).toBe(String(payload.byteLength));

    const get = await handleBazelR2Cache(
      new Request(`https://build.example.com/cas/${hash}`, { method: "GET" }),
      env,
    );
    expect(get.status).toBe(200);
    expect(await get.text()).toBe("compiled-object-bytes");
  });
});

describe("MCP io.modelcontextprotocol/files + io.modelcontextprotocol/tasks", () => {
  test("enforces -32021 when out-of-band file omits data without upload capability, issues upload_required when declared, and supports tasks/get + tasks/cancel", async () => {
    let fakeJobStatus: "working" | "completed" | "cancelled" = "working";
    const mockJobHub = {
      getByName() {
        return {
          async fetch(input: RequestInfo | URL, init?: RequestInit) {
            const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
            if (url.pathname === "/internal/request-state/create") {
              return Response.json({
                resultType: "upload_required",
                uploads: [
                  {
                    fileId: "repo-1",
                    path: "/uploads/tok_123",
                    method: "PUT",
                    headers: { "Content-Type": "application/gzip" },
                    credentials: "include",
                    expiresAt: "2026-12-13T00:00:00Z",
                  },
                ],
                requestState: "rst_signed_abc",
              });
            }
            if (url.pathname === "/internal/jobs/submit") {
              return Response.json({
                job_id: "job_test_1",
                status: fakeJobStatus,
                status_message: "Running on linux_01...",
                workspace_id: "job-test",
                routed_to: "node:linux_01",
                command: ["cargo", "test"],
                exit_code: fakeJobStatus === "completed" ? 0 : null,
                duration_ms: fakeJobStatus === "completed" ? 1200 : null,
                error: null,
                artifacts:
                  fakeJobStatus === "completed"
                    ? [
                        {
                          path: "dist/app.wasm",
                          name: "app.wasm",
                          r2_key: "cas/" + "a".repeat(64),
                          sha256: "a".repeat(64),
                          sha256_b64url: "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo",
                          size: 42,
                          mime_type: "application/wasm",
                        },
                      ]
                    : [],
                input_upload_id: null,
                delete_after_job: true,
                log_r2_key: null,
                log_tail: "test result: ok",
                log_bytes: 15,
                created_at: "2026-12-12T18:00:00.000Z",
                updated_at: "2026-12-12T18:00:01.000Z",
                ttl_ms: 3600000,
                poll_interval_ms: 1500,
              });
            }
            if (url.pathname === "/internal/jobs/job_test_1" && (!init?.method || init.method === "GET")) {
              return Response.json({
                job_id: "job_test_1",
                status: fakeJobStatus,
                status_message: fakeJobStatus === "completed" ? "Completed" : "Working",
                workspace_id: "job-test",
                routed_to: "node:linux_01",
                command: ["cargo", "test"],
                exit_code: fakeJobStatus === "completed" ? 0 : null,
                duration_ms: fakeJobStatus === "completed" ? 1200 : null,
                error: null,
                artifacts:
                  fakeJobStatus === "completed"
                    ? [
                        {
                          path: "dist/app.wasm",
                          name: "app.wasm",
                          r2_key: "cas/" + "a".repeat(64),
                          sha256: "a".repeat(64),
                          sha256_b64url: "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo",
                          size: 42,
                          mime_type: "application/wasm",
                        },
                      ]
                    : [],
                input_upload_id: null,
                delete_after_job: true,
                log_r2_key: null,
                log_tail: "test result: ok",
                log_bytes: 15,
                created_at: "2026-12-12T18:00:00.000Z",
                updated_at: "2026-12-12T18:00:01.000Z",
                ttl_ms: 3600000,
                poll_interval_ms: 1500,
              });
            }
            if (url.pathname === "/internal/jobs/job_test_1/cancel") {
              fakeJobStatus = "cancelled";
              return Response.json({ ok: true, job_id: "job_test_1" });
            }
            return new Response("not found", { status: 404 });
          },
        };
      },
    };

    const env = {
      CLOUDBUILD_TOKEN: "tok",
      JOB_HUB: mockJobHub,
    } as unknown as WorkerEnv;

    const post = (body: unknown) =>
      handleMcpRequest(
        new Request("https://build.example.com/mcp", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }),
        env,
      );

    // 1. Out-of-band file without declaring upload -> JSON-RPC -32021
    const noCap = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: {
            name: "cloudbuild_run",
            arguments: {
              command: ["cargo", "test"],
              archive: { id: "repo-1", mimeType: "application/gzip", size: 2_000_000 },
            },
          },
        })
      ).json()
    ) as { error?: { code: number } };
    expect(noCap.error?.code).toBe(-32021);

    // 2. Out-of-band file WITH upload + tasks capabilities -> upload_required FIRST (before any task!)
    const uploadReq = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 2,
          method: "tools/call",
          params: {
            name: "cloudbuild_run",
            arguments: {
              command: ["cargo", "test"],
              archive: { id: "repo-1", mimeType: "application/gzip", size: 2_000_000 },
            },
            _meta: {
              "io.modelcontextprotocol/clientCapabilities": {
                extensions: {
                  [EXT_FILES]: { upload: {}, download: {} },
                  [EXT_TASKS]: {},
                },
              },
            },
          },
        })
      ).json()
    ) as { result: { resultType: string; uploads: Array<{ fileId: string }>; requestState: string } };
    expect(uploadReq.result.resultType).toBe("upload_required");
    expect(uploadReq.result.uploads[0]?.fileId).toBe("repo-1");
    expect(uploadReq.result.requestState).toBe("rst_signed_abc");

    // 3. Running job with tasks capability -> resultType: "task"
    const taskResp = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 3,
          method: "tools/call",
          params: {
            name: "cloudbuild_run",
            arguments: { command: ["cargo", "test"] },
            _meta: {
              "io.modelcontextprotocol/clientCapabilities": {
                extensions: { [EXT_TASKS]: {}, [EXT_FILES]: { download: {} } },
              },
            },
          },
        })
      ).json()
    ) as { result: { resultType: string; taskId: string; status: string } };
    expect(taskResp.result.resultType).toBe("task");
    expect(taskResp.result.taskId).toBe("job_test_1");
    expect(taskResp.result.status).toBe("working");

    // 4. tasks/get when completed -> inlines CallToolResult + _meta["io.modelcontextprotocol/files"].downloads
    fakeJobStatus = "completed";
    const doneTask = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 4,
          method: "tasks/get",
          params: {
            taskId: "job_test_1",
            _meta: {
              "io.modelcontextprotocol/clientCapabilities": {
                extensions: { [EXT_TASKS]: {}, [EXT_FILES]: { download: {} } },
              },
            },
          },
        })
      ).json()
    ) as {
      result: {
        resultType: string;
        status: string;
        result: { _meta?: Record<string, { downloads: Array<{ name: string; path?: string }> }> };
      };
    };
    expect(doneTask.result.resultType).toBe("complete");
    expect(doneTask.result.status).toBe("completed");
    expect(doneTask.result.result._meta?.[EXT_FILES]?.downloads[0]?.name).toBe("app.wasm");
    expect(doneTask.result.result._meta?.[EXT_FILES]?.downloads[0]?.path).toMatch(/^\/downloads\//);

    // 5. tasks/cancel -> empty complete ack
    const cancelled = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 5,
          method: "tasks/cancel",
          params: { taskId: "job_test_1" },
        })
      ).json()
    ) as { result: { resultType: string } };
    expect(cancelled.result.resultType).toBe("complete");
  });
});

function buildCcfs0003Manifest(fileHashHex: string, fileSize: bigint): Uint8Array {
  const hashBytes = new Uint8Array(32);
  for (let i = 0; i < 32; i++) {
    hashBytes[i] = parseInt(fileHashHex.slice(i * 2, i * 2 + 2), 16);
  }
  const name = new TextEncoder().encode("index.js");
  const buf = new Uint8Array(16 + 28 + 4 + name.length + 1 + 32 + 1 + 8 + 8);
  const view = new DataView(buf.buffer);
  buf.set(new TextEncoder().encode("CCFS0003"), 0);
  view.setBigUint64(8, 1n, true);
  let at = 16;
  view.setBigUint64(at, 2n, true); at += 8;
  view.setBigUint64(at, 1n, true); at += 8;
  view.setUint32(at, 0o644, true); at += 4;
  view.setUint32(at, 1700000000, true); at += 4;
  view.setUint32(at, 0, true); at += 4;
  view.setUint32(at, name.length, true); at += 4;
  buf.set(name, at); at += name.length;
  buf[at++] = 1; // TAG_FILE
  buf.set(hashBytes, at); at += 32;
  buf[at++] = 0; // encoding raw
  view.setBigUint64(at, 0n, true); at += 8;
  view.setBigUint64(at, fileSize, true);
  return buf;
}

describe("VFS CacheLedger API & unified dashboard", () => {
  test("manifestBlobRefs decodes CCFS0003 refs and rejects invalid magic", () => {
    const h = toHex(blake3(new TextEncoder().encode("console.log(1)")));
    const manifest = buildCcfs0003Manifest(h, 14n);
    expect(manifestBlobRefs(manifest)).toEqual([h]);
    expect(manifestBlobRefs(buildCcfs0003Manifest(h, 0n))).toEqual([]);
    expect(() => manifestBlobRefs(new TextEncoder().encode("NOPE0000"))).toThrow(
      ManifestDecodeError,
    );
  });

  test("enforces BLAKE3 integrity on /api/b, publish-before-manifest on /api/m, CSRF on /api/admin, and renders dashboard", async () => {
    const r2Store = new Map<string, { data: Uint8Array; etag: string }>();
    const liveBlobs = new Set<string>();
    const liveRoots = new Map<string, { etag: string | null; bytes: number; blobs: number }>();

    const mockR2 = {
      async put(key: string, value: Uint8Array | ArrayBuffer | ReadableStream) {
        const data =
          value instanceof Uint8Array
            ? value
            : value instanceof ArrayBuffer
              ? new Uint8Array(value)
              : new Uint8Array(await new Response(value).arrayBuffer());
        const etag = `etag-${r2Store.size + 1}`;
        r2Store.set(key, { data, etag });
        return { key, size: data.byteLength, etag };
      },
      async get(key: string) {
        const entry = r2Store.get(key);
        if (!entry) return null;
        return {
          key,
          size: entry.data.byteLength,
          etag: entry.etag,
          body: new Response(entry.data.slice()).body!,
          async arrayBuffer() {
            return entry.data.buffer.slice(
              entry.data.byteOffset,
              entry.data.byteOffset + entry.data.byteLength,
            );
          },
        };
      },
      async head(key: string) {
        const entry = r2Store.get(key);
        return entry ? { key, size: entry.data.byteLength, etag: entry.etag } : null;
      },
      async delete(key: string) {
        r2Store.delete(key);
      },
    } as unknown as R2Bucket;

    const mockLedgerStub = {
      async has(_ns: string, hashes: string[]) {
        return hashes.filter((h) => !liveBlobs.has(h));
      },
      async beginUpload() {},
      async finishUpload(_ns: string, hash: string) {
        liveBlobs.add(hash);
      },
      async publish(
        _kind: string,
        name: string,
        bytes: number,
        refs: Array<{ hash: string }>,
        etag: string | null,
      ) {
        const missing = refs.map((r) => r.hash).filter((h) => !liveBlobs.has(h));
        if (missing.length > 0) return { ok: false as const, missing };
        liveRoots.set(name, { etag, bytes, blobs: refs.length });
        return { ok: true as const };
      },
      async use(_kind: string, name: string) {
        const row = liveRoots.get(name);
        return row ? { live: true as const, etag: row.etag } : { live: false as const };
      },
      async ensureIndexed() {},
      async collect() {
        return { startedAt: 1, finishedAt: 2, rootsExpired: 0, blobsDeleted: 0, bytesFreed: 0 };
      },
      async stats() {
        return {
          now: Date.now(),
          complete: true,
          policy: { retentionMs: 30 * 86400_000, maxStorageBytes: null, graceMs: 86400_000 },
          nextCollectionAt: null,
          blobs: [{ ns: "b" as const, count: liveBlobs.size, bytes: 14 }],
          unreferenced: { count: 0, bytes: 0 },
          roots: [{ kind: "tree" as const, count: liveRoots.size, bytes: 100, hits: 1 }],
          tools: [
            {
              tool: "pnpm",
              roots: liveRoots.size,
              bytes: 14,
              hits7d: 3,
              misses7d: 1,
              lastUsedAt: Date.now(),
            },
          ],
          trees: [...liveRoots.entries()].map(([name, r]) => ({
            name,
            tool: "pnpm",
            manifestBytes: r.bytes,
            bytes: 14,
            exclusiveBytes: 14,
            blobs: r.blobs,
            hits: 1,
            createdAt: Date.now(),
            lastUsedAt: Date.now(),
            expiresAt: Date.now() + 30 * 86400_000,
          })),
          runs: [],
        };
      },
    };

    const env = {
      ARTIFACTS: mockR2,
      CACHE_LEDGER: { getByName: () => mockLedgerStub } as unknown as WorkerEnv["CACHE_LEDGER"],
      MESH_HUB: {
        getByName: () => ({
          fetch: async () =>
            Response.json({
              nodes: [
                {
                  id: "mac-01",
                  os: "macos",
                  arch: "aarch64",
                  status: "online",
                  cpu_cores: 20,
                  memory_mb: 131072,
                  active_jobs: 1,
                  max_concurrency: 4,
                  roles: ["compute", "storage", "relay"],
                },
              ],
            }),
        }),
      } as unknown as WorkerEnv["MESH_HUB"],
    } as unknown as WorkerEnv;

    const payload = new TextEncoder().encode("console.log(1)");
    const hash = toHex(blake3(payload));
    const manifest = buildCcfs0003Manifest(hash, BigInt(payload.byteLength));

    const badPut = await handleVfsApiRequest(
      new Request(`https://cb.test/api/b/${hash}`, { method: "PUT", body: "corrupted" }),
      env,
      `/api/b/${hash}`,
    );
    expect(badPut.status).toBe(400);

    const earlyManifest = await handleVfsApiRequest(
      new Request("https://cb.test/api/m/pnpm-macos-abc", { method: "PUT", body: manifest.slice() }),
      env,
      "/api/m/pnpm-macos-abc",
    );
    expect(earlyManifest.status).toBe(409);

    const goodPut = await handleVfsApiRequest(
      new Request(`https://cb.test/api/b/${hash}`, { method: "PUT", body: payload.slice() }),
      env,
      `/api/b/${hash}`,
    );
    expect(goodPut.status).toBe(200);

    const goodManifest = await handleVfsApiRequest(
      new Request("https://cb.test/api/m/pnpm-macos-abc", { method: "PUT", body: manifest.slice() }),
      env,
      "/api/m/pnpm-macos-abc",
    );
    expect(goodManifest.status).toBe(200);

    const getManifest = await handleVfsApiRequest(
      new Request("https://cb.test/api/m/pnpm-macos-abc", { method: "GET" }),
      env,
      "/api/m/pnpm-macos-abc",
    );
    expect(getManifest.status).toBe(200);

    const noHdr = await handleVfsApiRequest(
      new Request("https://cb.test/api/admin/collect", { method: "POST" }),
      env,
      "/api/admin/collect",
    );
    expect(noHdr.status).toBe(400);

    const okCollect = await handleVfsApiRequest(
      new Request("https://cb.test/api/admin/collect", {
        method: "POST",
        headers: { "x-cloudbuild-request": "1" },
      }),
      env,
      "/api/admin/collect",
    );
    expect(okCollect.status).toBe(200);

    const dash = await renderDashboardResponse(new Request("https://cb.test/"), env);
    expect(dash.status).toBe(200);
    const html = await dash.text();
    expect(html).toContain("mac-01");
    expect(html).toContain("pnpm-macos-abc");
  });

  test("dynamic capability probes: headers, shell prereqs, and min_version routing", () => {
    const probes: CapabilityProbe[] = [
      { name: "spock", kind: "command", bin: "spock", args: ["--version"], min_version: "0.17.0" },
      { name: "cuda-smi", kind: "shell", shell: "bash", script: "command -v nvidia-smi" },
    ];
    const headers = new Headers({
      "X-Cloudbuild-Probes": encodeProbesHeader(probes),
      "X-Cloudbuild-Fallback": "none",
    });
    const parsed = parseConstraintsFromHeaders(headers);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) throw new Error(parsed.error);
    expect(parsed.constraints.require_tags).toEqual(["spock", "cuda-smi"]);
    expect(parsed.constraints.min_versions).toEqual({ spock: "0.17.0" });
    expect(parsed.constraints.probes?.length).toBe(2);

    // Object parsing also accepts probes + min_versions cleanly.
    const parsedObj = parseConstraintsFromObject({
      probes,
      fallback: "none",
    });
    expect(parsedObj.ok).toBe(true);

    const nowMs = Date.now();
    const baseNode = (
      id: string,
      os: "macos" | "linux" | "windows",
      tags: string[],
      props?: Record<string, string>,
    ): LiveNodeView => ({
      node_id: id,
      online: true,
      capabilities: {
        node_id: id,
        hostname: id,
        os,
        arch: os === "macos" ? "aarch64" : "x86_64",
        cpu_cores: 16,
        total_memory_mb: 32768,
        gpus: [],
        toolchains: [],
        tags,
        properties: props,
        max_concurrency: 4,
        protocol_version: 1,
      },
      telemetry: {
        load_avg_1m: 0.2,
        free_memory_mb: 16384,
        disk_free_gb: 100,
        active_jobs: 0,
        warm_workspaces: [],
        uptime_secs: 60,
      },
      connected_at: new Date(nowMs).toISOString(),
      last_seen_at: new Date(nowMs).toISOString(),
      last_heartbeat_ms: nowMs,
      total_jobs: 0,
    });

    const winNoBash = baseNode("win_01", "windows", ["shell:pwsh"]);
    expect(nodeHasShellPrereq(winNoBash.capabilities, probes[1]!)).toBe(false);
    expect(nodeHasShellPrereq(winNoBash.capabilities, probes[0]!)).toBe(true);

    const oldSpock = baseNode("old-mac", "macos", ["spock", "cuda-smi", "shell:bash"], {
      spock: "0.16.4",
    });
    const newSpock = baseNode("mac-01", "macos", ["spock", "cuda-smi", "shell:bash"], {
      spock: "0.17.0",
    });

    expect(versionSatisfiesMin("0.17.0", "0.17.0")).toBe(true);
    expect(versionSatisfiesMin("0.16.4", "0.17.0")).toBe(false);

    const decision = routeBuild(parsed.constraints, "ws-1", [oldSpock, newSpock, winNoBash], nowMs);
    expect(decision.kind).toBe("agent");
    if (decision.kind === "agent") {
      expect(decision.node_id).toBe("mac-01");
    }

    // When no host satisfies the probed capability + min_version, fail cleanly with 503.
    const noMatch = routeBuild(parsed.constraints, "ws-1", [oldSpock, winNoBash], nowMs);
    expect(noMatch.kind).toBe("reject");
    if (noMatch.kind === "reject") {
      expect(noMatch.status).toBe(503);
      expect(noMatch.reason).toContain("0.16.4 < 0.17.0");
    }
  });
});

describe("Control plane live limits, API & MCP tools", () => {
  test("normalizeClusterConfig clamps bounds and supports null maxCloudContainers", () => {
    const cfg = normalizeClusterConfig({
      clusterOverflowRatio: 0.2,
      nodeOverloadRatio: 9.0,
      warmMaxLoadRatio: 1.8,
      allowCloudOverflow: false,
      maxCloudContainers: 4,
      maxJobTimeoutSecs: 10,
      defaultCloudImage: "bun-vite",
    });
    expect(cfg.clusterOverflowRatio).toBe(0.5);
    expect(cfg.nodeOverloadRatio).toBe(4.0);
    expect(cfg.warmMaxLoadRatio).toBe(1.0);
    expect(cfg.allowCloudOverflow).toBe(false);
    expect(cfg.maxCloudContainers).toBe(4);
    expect(cfg.maxJobTimeoutSecs).toBe(30);
    expect(cfg.defaultCloudImage).toBe("bun-vite");

    const reset = normalizeClusterConfig({ maxCloudContainers: null }, cfg);
    expect(reset.maxCloudContainers).toBeNull();
    expect(DEFAULT_CLUSTER_CONFIG.clusterOverflowRatio).toBe(0.85);
  });

  test("routeBuild enforces live RoutingPolicy thresholds and maxCloudContainers cap", () => {
    const nowMs = Date.now();
    const warmLinux: LiveNodeView = {
      node_id: "linux-01",
      online: true,
      capabilities: {
        node_id: "linux-01",
        hostname: "linux-01",
        os: "linux",
        arch: "x86_64",
        cpu_cores: 16,
        total_memory_mb: 32768,
        gpus: [],
        toolchains: ["rust"],
        tags: ["rust"],
        max_concurrency: 8,
        protocol_version: 1,
      },
      telemetry: {
        active_jobs: 1,
        load_avg_1m: 11.2, // 70% load
        free_memory_mb: 20000,
        disk_free_gb: 200,
        uptime_secs: 3600,
        warm_workspaces: [],
      },
      last_heartbeat_ms: nowMs,
      connected_at: null,
      last_seen_at: new Date(nowMs).toISOString(),
      total_jobs: 0,
    };

    const req = parseConstraintsFromObject({ os: "linux", fallback: "container" });
    expect(req.ok).toBe(true);
    if (!req.ok) return;

    // Default 85% overflow stays on mesh at 70% load.
    const dDefault = routeBuild(req.constraints, "ws-1", [warmLinux], nowMs);
    expect(dDefault.kind).toBe("agent");

    // Lowering overflow to 65% spills to Cloudflare Container immediately.
    const dOverflow = routeBuild(req.constraints, "ws-1", [warmLinux], nowMs, {
      clusterOverflowRatio: 0.65,
      allowCloudOverflow: true,
    });
    expect(dOverflow.kind).toBe("container");

    // Pausing cloud overflow keeps the build on the mesh peer even above 65%.
    const dPaused = routeBuild(req.constraints, "ws-1", [warmLinux], nowMs, {
      clusterOverflowRatio: 0.65,
      allowCloudOverflow: false,
    });
    expect(dPaused.kind).toBe("agent");

    // Reaching maxCloudContainers blocks cloud fallback cleanly with 503 when no peers exist.
    const dCapped = routeBuild(req.constraints, "ws-1", [], nowMs, {
      maxCloudContainers: 2,
      activeCloudContainers: 2,
    });
    expect(dCapped.kind).toBe("reject");
    if (dCapped.kind === "reject") {
      expect(dCapped.status).toBe(503);
      expect(dCapped.reason).toContain("cloud container limit reached");
    }
  });

  test("control API & /mcp config_get/config_set/cluster_status round-trip via KeystoneDB", async () => {
    const keystone = createMockKeystone();
    const env = {
      CLOUDBUILD_TOKEN: "test-token",
      KEYSTONE: keystone,
    } as unknown as WorkerEnv;

    // Initial config via control API
    const getRes = await handleControlApiRequest(
      new Request("https://cb.example/api/control/config"),
      env,
      new URL("https://cb.example/api/control/config"),
    );
    expect(getRes.status).toBe(200);
    const initial = (await getRes.json()) as { config: { clusterOverflowRatio: number } };
    expect(initial.config.clusterOverflowRatio).toBe(0.85);

    // Update via PUT /api/control/config
    const putRes = await handleControlApiRequest(
      new Request("https://cb.example/api/control/config", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          clusterOverflowRatio: 0.72,
          maxCloudContainers: 6,
          allowCloudOverflow: false,
        }),
      }),
      env,
      new URL("https://cb.example/api/control/config"),
    );
    expect(putRes.status).toBe(200);
    const updated = (await putRes.json()) as {
      ok: boolean;
      config: { clusterOverflowRatio: number; maxCloudContainers: number; allowCloudOverflow: boolean };
    };
    expect(updated.ok).toBe(true);
    expect(updated.config.clusterOverflowRatio).toBe(0.72);
    expect(updated.config.maxCloudContainers).toBe(6);
    expect(updated.config.allowCloudOverflow).toBe(false);

    // Read back via /mcp config_get and mutate via /mcp config_set
    const mcpGet = await handleMcpRequest(
      new Request("https://cb.example/mcp", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "config_get", arguments: {} },
        }),
      }),
      env,
    );
    const mcpGetJson = (await mcpGet.json()) as {
      result: { structuredContent: { config: { maxCloudContainers: number } } };
    };
    expect(mcpGetJson.result.structuredContent.config.maxCloudContainers).toBe(6);

    const mcpSet = await handleMcpRequest(
      new Request("https://cb.example/mcp", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 2,
          method: "tools/call",
          params: {
            name: "config_set",
            arguments: { allowCloudOverflow: true, maxCloudContainers: null },
          },
        }),
      }),
      env,
    );
    const mcpSetJson = (await mcpSet.json()) as {
      result: { structuredContent: { config: { allowCloudOverflow: boolean; maxCloudContainers: null } } };
    };
    expect(mcpSetJson.result.structuredContent.config.allowCloudOverflow).toBe(true);
    expect(mcpSetJson.result.structuredContent.config.maxCloudContainers).toBeNull();

    // cluster_status returns unified fleet, jobs, config & builds
    const mcpStatus = await handleMcpRequest(
      new Request("https://cb.example/mcp", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 3,
          method: "tools/call",
          params: { name: "cluster_status", arguments: {} },
        }),
      }),
      env,
    );
    const statusJson = (await mcpStatus.json()) as {
      result: { structuredContent: { ok: boolean; config: { clusterOverflowRatio: number } } };
    };
    expect(statusJson.result.structuredContent.ok).toBe(true);
    expect(statusJson.result.structuredContent.config.clusterOverflowRatio).toBe(0.72);

    // Overview endpoint & dashboard HTML render cleanly
    const ovRes = await handleControlApiRequest(
      new Request("https://cb.example/api/control/overview"),
      env,
      new URL("https://cb.example/api/control/overview"),
    );
    expect(ovRes.status).toBe(200);
    const ov = (await ovRes.json()) as { mcpTools: Array<{ name: string }> };
    expect(ov.mcpTools.some((t) => t.name === "cluster_status")).toBe(true);
    expect(ov.mcpTools.some((t) => t.name === "config_set")).toBe(true);

    const dash = await renderDashboardResponse(new Request("https://cb.example/"), env);
    expect(dash.status).toBe(200);
    const html = await dash.text();
    expect(html).toContain("CloudBuild Control Plane");
    expect(html).toContain("/api/control/overview");

    // Verify metadata helpers directly
    const directCfg = await getClusterConfig(keystone);
    expect(directCfg.clusterOverflowRatio).toBe(0.72);
    const saved = await setClusterConfig(keystone, { defaultCloudImage: "bun-vite" });
    expect(saved.defaultCloudImage).toBe("bun-vite");
  });

  test("routeBuild enforces per-node capacity commitments (max_load_ratio, min_free_ram_mb, committed_memory_mb)", () => {
    const now = 1_700_000_000_000;
    const laptop: LiveNodeView = {
      node_id: "dev-laptop",
      online: true,
      connected_at: "2026-01-01T00:00:00Z",
      last_seen_at: "2026-01-01T00:00:00Z",
      total_jobs: 0,
      capabilities: {
        node_id: "dev-laptop",
        hostname: "dev-laptop",
        os: "macos",
        arch: "aarch64",
        cpu_cores: 12,
        total_memory_mb: 49_152,
        gpus: [],
        toolchains: ["cargo"],
        tags: ["macos", "aarch64"],
        max_concurrency: 4,
        protocol_version: 2,
        committed_cores: 4,
        committed_memory_mb: 16_384,
        min_free_ram_mb: 16_384,
        max_load_ratio: 0.5,
        low_priority: true,
      },
      telemetry: {
        load_avg_1m: 7.2, // 60% > laptop's 50% ceiling
        free_memory_mb: 24_000,
        disk_free_gb: 200,
        active_jobs: 0,
        warm_workspaces: [],
        uptime_secs: 100,
      },
      last_heartbeat_ms: now,
    };

    const studio: LiveNodeView = {
      node_id: "mac-01",
      online: true,
      connected_at: "2026-01-01T00:00:00Z",
      last_seen_at: "2026-01-01T00:00:00Z",
      total_jobs: 0,
      capabilities: {
        node_id: "mac-01",
        hostname: "mac-01",
        os: "macos",
        arch: "aarch64",
        cpu_cores: 20,
        total_memory_mb: 131_072,
        gpus: [],
        toolchains: ["cargo"],
        tags: ["macos", "aarch64"],
        max_concurrency: 12,
        protocol_version: 2,
      },
      telemetry: {
        load_avg_1m: 16.0, // 80%, still under cluster 1.25 ceiling
        free_memory_mb: 80_000,
        disk_free_gb: 500,
        active_jobs: 0,
        warm_workspaces: [],
        uptime_secs: 100,
      },
      last_heartbeat_ms: now,
    };

    // 1. Per-node max_load_ratio (0.50) routes around laptop onto studio
    const d1 = routeBuild(
      { os: "macos", gpu: false, require_tags: [], fallback: "none" },
      "ws-1",
      [laptop, studio],
      now,
    );
    expect(d1).toMatchObject({ kind: "agent", node_id: "mac-01" });

    // 2. min_free_ram_mb reserve blocks laptop when free RAM drops below floor
    const lowRamLaptop: LiveNodeView = {
      ...laptop,
      telemetry: { ...laptop.telemetry!, load_avg_1m: 1.0, free_memory_mb: 10_000 },
    };
    const d2 = routeBuild(
      { os: "macos", gpu: false, require_tags: [], fallback: "none" },
      "ws-1",
      [lowRamLaptop],
      now,
    );
    expect(d2.kind).toBe("reject");

    // 3. committed_memory_mb caps eligible RAM against job min_memory_mb
    const idleLaptop: LiveNodeView = {
      ...laptop,
      telemetry: { ...laptop.telemetry!, load_avg_1m: 1.0, free_memory_mb: 32_000 },
    };
    const d3 = routeBuild(
      { os: "macos", gpu: false, require_tags: [], min_memory_mb: 24_576, fallback: "none" },
      "ws-1",
      [idleLaptop],
      now,
    );
    expect(d3.kind).toBe("reject");
  });
});
