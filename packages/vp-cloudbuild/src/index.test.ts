import { describe, expect, test } from "bun:test";
import {
  buildCloudBuildArgs,
  buildVfsMountArgs,
  inferBuildCommand,
  isRemoteOffloadBypassed,
} from "./index.ts";

describe("vp-cloudbuild", () => {
  test("detects recursion guard env vars cleanly", () => {
    expect(isRemoteOffloadBypassed({})).toBe(false);
    expect(isRemoteOffloadBypassed({ CLOUDBUILD: "local" })).toBe(true);
    expect(isRemoteOffloadBypassed({ CARGO_CLOUD: "off" })).toBe(true);
    expect(isRemoteOffloadBypassed({ VP_CLOUDBUILD: "0" })).toBe(true);
  });

  test("infers vp build vs vite build and forwards flags", () => {
    expect(inferBuildCommand(["node", "/usr/local/bin/vp", "build", "--mode", "prod"])).toEqual([
      "vp",
      "build",
      "--mode",
      "prod",
    ]);
    expect(inferBuildCommand(["bun", "/repo/node_modules/.bin/vite", "build"])).toEqual([
      "vite",
      "build",
    ]);
  });

  test("builds full cloudbuild exec CLI args with routing constraints and outDir", () => {
    const args = buildCloudBuildArgs(
      {
        host: "cf",
        os: "linux",
        gpu: true,
        require: ["docker", "vp"],
        noContainer: true,
      },
      "build/client",
      ["node", "/opt/bin/vp", "build"],
    );
    expect(args).toEqual([
      "--host",
      "cf",
      "--os",
      "linux",
      "--gpu",
      "--no-container",
      "--require",
      "docker",
      "--require",
      "vp",
      "exec",
      "--preserve-dir",
      "node_modules",
      "--preserve-dir",
      ".vite",
      "--artifact-dir",
      "build/client",
      "--",
      "vp",
      "build",
    ]);
  });

  test("builds lazy VFS mount args cleanly without PATH shims", () => {
    expect(buildVfsMountArgs({ host: "cf" }, "/repo")).toEqual([
      "--host",
      "cf",
      "mount",
      "/repo",
    ]);
    expect(
      buildVfsMountArgs({ mountTree: "pnpm-darwin-arm64-abc123" }, "/repo/node_modules"),
    ).toEqual(["mount", "--tree", "pnpm-darwin-arm64-abc123", "/repo/node_modules"]);
  });
});
