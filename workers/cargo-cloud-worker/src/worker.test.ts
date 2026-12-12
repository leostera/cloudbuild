import { describe, expect, test } from "bun:test";

import { authorizeRequest, constantTimeEqual } from "./auth.ts";

const WORKSPACE_ID_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;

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
    const env = { CARGO_CLOUD_TOKEN: "super-secret-token" };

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
