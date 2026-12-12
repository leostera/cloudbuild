import { describe, expect, test } from "bun:test";

import { authorizeRequest, constantTimeEqual } from "./auth.ts";
import { handleMcpRequest } from "./mcp.ts";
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
        { KEYSTONE: keystone },
      );

    const init = (await (await post({ jsonrpc: "2.0", id: 1, method: "initialize" })).json()) as {
      result: { serverInfo: { name: string } };
    };
    expect(init.result.serverInfo.name).toBe("cloudbuild");

    const listTools = (
      await (await post({ jsonrpc: "2.0", id: 2, method: "tools/list" })).json()
    ) as { result: { tools: Array<{ name: string }> } };
    expect(listTools.result.tools.map((t) => t.name)).toEqual([
      "list_nodes",
      "get_node",
      "route_preview",
      "list_workspaces",
      "list_builds",
      "get_build",
      "build_stats",
    ]);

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
