import { spawnSync } from "node:child_process";
import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";

export interface CloudBuildPluginOptions {
  /** Enable/disable remote offload (default: true; always bypassed when CLOUDBUILD=local). */
  enabled?: boolean;
  /** Lazily mount cached `node_modules` via `cloudbuild mount` before dev/build if absent (zero PATH shims). */
  autoMount?: boolean;
  /** Explicit VFS tree manifest name for `autoMount` (defaults to lockfile auto-detection). */
  mountTree?: string;
  /** CloudBuild host alias from ~/.config/cloudbuild/config.toml (defaults to default_host). */
  host?: string;
  /** Pin to a specific mesh node id (e.g. "linux_01", "mac-01"). */
  node?: string;
  /** Require OS on target node ("linux" | "macos" | "windows"). */
  os?: "linux" | "macos" | "windows";
  /** Require CPU arch ("x86_64" | "aarch64"). */
  arch?: "x86_64" | "aarch64";
  /** Require a GPU node. */
  gpu?: boolean;
  /** Require capability tags (e.g. ["docker", "cuda", "xcode"]). */
  require?: string[];
  /** Disable Cloudflare Container fallback when no mesh node matches. */
  noContainer?: boolean;
  /** Directories preserved on remote host across syncs (default: ["node_modules", ".vite"]). */
  preserveDirs?: string[];
  /** Output directories fetched back after build (default: resolved build.outDir or ["dist"]). */
  artifactDirs?: string[];
  /** Override the remote build command (default: auto-detected `vp build` or `vite build`). */
  command?: string[];
  /** Path to `cloudbuild` binary (default: "cloudbuild"). */
  bin?: string;
}

export interface MinimalViteResolvedConfig {
  command?: "build" | "serve";
  root?: string;
  build?: {
    outDir?: string;
  };
}

export interface MinimalVitePlugin {
  name: string;
  enforce?: "pre" | "post";
  apply?: "build" | "serve";
  configResolved?: (config: MinimalViteResolvedConfig) => void;
  buildStart?: () => void;
}

export function isRemoteOffloadBypassed(env: NodeJS.ProcessEnv = process.env): boolean {
  for (const key of ["CLOUDBUILD", "CARGO_CLOUD", "VP_CLOUDBUILD"]) {
    const val = env[key]?.trim().toLowerCase();
    if (val === "0" || val === "false" || val === "local" || val === "off") {
      return true;
    }
  }
  return false;
}

/** Build the exact `cloudbuild` CLI argv for a Vite / Vite+ build offload. */
export function buildCloudBuildArgs(
  options: CloudBuildPluginOptions,
  resolvedOutDir = "dist",
  argv: string[] = process.argv,
): string[] {
  const args: string[] = [];

  if (options.host) args.push("--host", options.host);
  if (options.node) args.push("--node", options.node);
  if (options.os) args.push("--os", options.os);
  if (options.arch) args.push("--arch", options.arch);
  if (options.gpu) args.push("--gpu");
  if (options.noContainer) args.push("--no-container");
  if (options.require && options.require.length > 0) {
    for (const tag of options.require) {
      if (tag.trim()) args.push("--require", tag.trim());
    }
  }

  args.push("exec");

  const preserveDirs = options.preserveDirs ?? ["node_modules", ".vite"];
  for (const dir of preserveDirs) {
    args.push("--preserve-dir", dir);
  }

  const artifactDirs =
    options.artifactDirs && options.artifactDirs.length > 0
      ? options.artifactDirs
      : [resolvedOutDir || "dist"];
  for (const dir of artifactDirs) {
    args.push("--artifact-dir", dir);
  }

  const remoteCmd = options.command ?? inferBuildCommand(argv);
  args.push("--", ...remoteCmd);
  return args;
}

/** Detect whether the user invoked `vp` (Vite+) or `vite` and preserve build flags. */
export function inferBuildCommand(argv: string[]): string[] {
  const joined = argv.slice(0, 3).join(" ");
  const isVp = /(?:^|[/\\])vp(?:\.exe)?(?:\s|$)/.test(joined) || argv.includes("vp");
  const buildIdx = argv.indexOf("build");
  const extraFlags = buildIdx >= 0 ? argv.slice(buildIdx + 1) : [];
  return isVp ? ["vp", "build", ...extraFlags] : ["vite", "build", ...extraFlags];
}

/** Run any arbitrary command remotely via CloudBuild (useful in `vp` task scripts). */
export function runRemote(command: string[], options: CloudBuildPluginOptions = {}): number {
  const bin = options.bin ?? "cloudbuild";
  const args = buildCloudBuildArgs({ ...options, command });
  const res = spawnSync(bin, args, { stdio: "inherit" });
  if (res.error) {
    throw new Error(`vp-cloudbuild: failed to spawn \`${bin}\`: ${res.error.message}`);
  }
  return res.status ?? 1;
}

/** Build the exact `cloudbuild mount` CLI argv for lazy VFS dependency mounting. */
export function buildVfsMountArgs(
  options: CloudBuildPluginOptions,
  rootDir?: string,
): string[] {
  const args: string[] = [];
  if (options.host) args.push("--host", options.host);
  args.push("mount");
  if (options.mountTree) args.push("--tree", options.mountTree);
  if (rootDir) args.push(rootDir);
  return args;
}

/** Best-effort lazy VFS mount of `node_modules` when `autoMount: true` and directory is absent/empty. */
export function maybeAutoMountVfs(
  options: CloudBuildPluginOptions,
  rootDir: string = process.cwd(),
): boolean {
  if (!options.autoMount) return false;
  const nm = join(rootDir, "node_modules");
  if (existsSync(nm)) {
    try {
      if (readdirSync(nm).length > 0) return false;
    } catch {
      return false;
    }
  }
  const bin = options.bin ?? "cloudbuild";
  const args = buildVfsMountArgs(options, options.mountTree ? nm : rootDir);
  const res = spawnSync(bin, args, { stdio: "inherit" });
  return !res.error && res.status === 0;
}

/**
 * Vite & Vite+ (`vp`) plugin that offloads `vp build` / `vite build` to CloudBuild Mesh
 * or Cloudflare Containers and fetches `dist/` back transparently.
 *
 * When `autoMount: true`, also lazily mounts cached `node_modules` via `cloudbuild mount`
 * (NFSv3/FUSE with L2 LAN + R2 tiering) — zero PATH shims required.
 *
 * On the remote node, CloudBuild sets `CLOUDBUILD=local`, so the plugin automatically
 * becomes a no-op and lets the remote build execute natively with zero recursion.
 */
export function cloudbuild(options: CloudBuildPluginOptions = {}): MinimalVitePlugin {
  let outDir = "dist";
  let isBuild = false;

  return {
    name: "vp-cloudbuild",
    enforce: "pre",
    apply: "build",
    configResolved(config) {
      isBuild = config.command === "build";
      if (config.build?.outDir) {
        outDir = config.build.outDir;
      }
      if (options.autoMount && !isRemoteOffloadBypassed()) {
        maybeAutoMountVfs(options, config.root ?? process.cwd());
      }
    },
    buildStart() {
      if (!isBuild || options.enabled === false || isRemoteOffloadBypassed()) {
        return;
      }
      const bin = options.bin ?? "cloudbuild";
      const args = buildCloudBuildArgs(options, outDir);
      const res = spawnSync(bin, args, { stdio: "inherit" });
      if (res.error) {
        throw new Error(`vp-cloudbuild: failed to run \`${bin}\`: ${res.error.message}`);
      }
      // Remote build already produced & fetched `dist/` into the local workspace; stop local bundling.
      process.exit(res.status ?? 1);
    },
  };
}

export default cloudbuild;
