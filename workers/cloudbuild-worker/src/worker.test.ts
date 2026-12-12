import { describe, expect, test } from "bun:test";

import { authorizeRequest, constantTimeEqual } from "./auth.ts";
import { blake3Hex } from "./blake3.ts";
import type { WorkerEnv } from "./build-box.ts";
import { EXT_FILES, EXT_TASKS, handleMcpRequest } from "./mcp.ts";
import {
  parseConstraintsFromHeaders,
  routeBuild,
  type LiveNodeView,
} from "./mesh-router.ts";
import {
  recordBuildSession,
  recordMeshNode,
  recordWorkspaceSnapshot,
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
