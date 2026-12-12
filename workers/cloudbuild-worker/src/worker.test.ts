import { describe, expect, test } from "bun:test";

import { authorizeRequest, constantTimeEqual } from "./auth.ts";
import { handleMcpRequest } from "./mcp.ts";
import {
  recordBuildSession,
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

describe("/mcp + KeystoneDB metadata", () => {
  test("serves initialize, tools/list, and KeystoneDB-backed build queries", async () => {
    const keystone = createMockKeystone();
    await recordBuildSession(keystone, {
      sessionId: "sess-1",
      workspaceId: "cloudbuild-main",
      imageName: "rust-stable",
      instance: "standard-4",
      startedAt: "2026-12-12T15:00:00.000Z",
      coldStart: true,
      restoredSnapshot: false,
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
        keystone,
      );

    const init = (await (await post({ jsonrpc: "2.0", id: 1, method: "initialize" })).json()) as {
      result: { serverInfo: { name: string } };
    };
    expect(init.result.serverInfo.name).toBe("cloudbuild");

    const listTools = (
      await (await post({ jsonrpc: "2.0", id: 2, method: "tools/list" })).json()
    ) as { result: { tools: Array<{ name: string }> } };
    expect(listTools.result.tools.map((t) => t.name)).toEqual([
      "list_workspaces",
      "list_builds",
      "get_build",
      "build_stats",
    ]);

    const stats = (
      await (
        await post({
          jsonrpc: "2.0",
          id: 3,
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
          id: 4,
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
